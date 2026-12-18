/*-------------------------------------------------------------------------
 *
 * tempcat.c
 *	  In-memory catalog for temporary table metadata.
 *
 * Temporary table metadata (pg_class rows, pg_attribute rows, index entries,
 * etc.) is stored entirely in backend-private memory instead of on-disk
 * pg_catalog tables.  Virtual tuples are mixed with regular on-disk tuples
 * during system catalog scans so the rest of the system sees a unified view.
 *
 * The rows themselves need no MVCC bookkeeping (xmin/xmax): transaction
 * support uses a simple snapshot stack, where each transaction or
 * subtransaction pushes a copy of the current state, and commit/abort pops
 * or discards it.  The only shared state is the small fixed-size registry
 * of dependency edges and OID reservations (tempcat_registry.c): cluster
 * decisions such as drops of shared objects, the OID allocator's collision
 * loop and vacuum's frozenxid horizon must account for live temporary
 * objects of other sessions.
 *
 * This solves the pg_catalog bloating problem caused by applications that
 * create and drop many temporary tables.  Without this, every temp table
 * leaves dead tuples in shared catalog tables, triggering expensive
 * autovacuum runs that affect the entire database.
 *
 * The feature is gated by the GUC gp_enable_temp_memory_catalog.  When
 * enabled, DDL functions wrap temp-table operations in
 * BEGIN_TEMP_TABLE_SCOPE / END_TEMP_TABLE_SCOPE (see tempcat.h), and the
 * catalog DML layer (CatalogTupleInsert, etc.) redirects writes to this
 * module.  System catalog scans (systable_beginscan, etc.) merge virtual
 * tuples from tempcat alongside regular on-disk tuples.
 *
 * Portions Copyright (c) 1996-2016, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * IDENTIFICATION
 *	  src/backend/access/common/tempcat.c
 *
 *-------------------------------------------------------------------------
 */
 
#include "postgres.h"

#include "pgstat.h"
#include "miscadmin.h"
#include "storage/ipc.h"
#include "access/tempcat.h"
#include "cdb/cdbvars.h"
#include "access/relscan.h"
#include "access/xact.h"
#include "access/valid.h"
#include "access/memtup.h"
#include "access/sysattr.h"
#include "access/htup_details.h"
#include "access/table.h"
#include "catalog/dependency.h"
#include "catalog/pg_class.h"
#include "catalog/pg_namespace.h"
#include "catalog/pg_type.h"
#include "catalog/pg_type_d.h"
#include "catalog/pg_depend.h"
#include "catalog/pg_inherits.h"
#include "catalog/pg_statistic.h"
#include "storage/bufmgr.h"
#include "utils/builtins.h"
#include "utils/rel.h"
#include "utils/syscache.h"
#include "utils/inval.h"
#include "utils/memutils.h"
#include "lib/stringinfo.h"

/*****************************************************************************
		  TYPEDEFS, MACRO DECLARATIONS AND CONST STATIC VARIABLES
 *****************************************************************************/

/*
 * Maximum number of scan key columns supported by tempcat scans.
 * The widest system catalog indexes have 4 columns (e.g. pg_amop_fam_strat,
 * pg_seclabel_object, pg_depend_depender).  If a future catalog index exceeds
 * this, tempcat_beginscan has an assert.
 */
#define TempcatIndexMaxAttributes 4

/* List of in-memory tuples. */
typedef struct
{
	dlist_node	node;
	HeapTuple	tup;
}	DListHeapTuple;

/* List of virtual tuples of single relation */
typedef struct
{
	dlist_node	node;
	Oid			relid;
	int			tuples_num;		/* number of virtual tuples */
	dlist_head	tuples;			/* list of virtual tuples */
}	TempcatSnapshotRelationData;

struct TempCatScanData
{
	TempcatSnapshotRelationData *rel;
	TupleDesc	tupdesc;
	int			nkeys;
	ScanKeyData	keyData[TempcatIndexMaxAttributes];
	bool scan_finish_returned;
	bool inmem_tuplist_init_done;
	dlist_head inmem_tuplist;		/* list of virtual tuples */
};

/*
 * Snapshot represents state of virtual heap for current transaction or
 * subtransaction.
 */
struct TempcatSnapshotData
{
	/* Previous snapshot to rollback to. */
	struct TempcatSnapshotData *prev;
	/* State of relations that can contain virtual tuples */
	dlist_head relationData; /* TempcatSnapshotRelationData::node */
}	TempcatSnapshotData;

typedef struct TempcatSnapshotData *TempcatSnapshot;

/* Determine whether given snapshot is a root snapshot. */
#define TempcatSnapshotIsRoot(sn) ( !PointerIsValid((sn)->prev) )

/* Determine whether there is a transaction in progress. */
#define TempcatTransactionInProgress() \
	( PointerIsValid(TempcatSnapshotGetCurrent()->prev))

/*****************************************************************************
							 GLOBAL VARIABLES
 *****************************************************************************/

/* Memory context used to store virtual catalog */
static MemoryContext LocalMemoryContextPrivate = NULL;

/* Whether in-memory catalog feature is enabled */
bool enable_temp_memory_catalog = false;
/* Whether current DDL operation targets a temp table (see tempcat.h) */
bool temp_table_scope = false;
/* Counters used to generate unique virtual ItemPointers */
static uint32 CurrentTempcatBlockId = 0;
static uint16 CurrentTempcatOffset = 1; /* NB: 0 is considered invalid */

/* Current snapshot */
static TempcatSnapshot CurrentTempcatSnapshotPrivate = NULL;

/*
 * Snapshot parked by PrepareTransaction() until COMMIT/ROLLBACK PREPARED
 * finishes the transaction in this backend.  An outcome delivered to a
 * different backend (gang reset, crash recovery) finds nothing parked: the
 * parked changes die with this session, like all tempcat state.
 */
static TempcatSnapshot PendingPreparedSnapshot = NULL;

/* Dirty flag: set when tempcat content changes, cleared after serialization */
static bool TempcatDirtyFlag = false;

/*
 * Set when this transaction changed virtual catalog rows.  A QE reports it
 * to the dispatcher with the ReadyForQuery 'x' message, so that a
 * transaction which changed in-memory catalog rows is committed in two
 * phases: with a one-phase commit, a failure at commit on one segment (a
 * deferred constraint, for instance) cannot undo catalog changes already
 * committed on the other segments, and the session ends up with some
 * segments having applied the DDL and some not.  Only rows this backend
 * wrote itself count: a reader that receives its rows by deserialization
 * sets no flag, or every read-only transaction over the temporary tables
 * would be committed in two phases as well.  Like a WAL write, the flag
 * survives subtransaction rollback and is cleared only when the next
 * transaction starts.
 */
static bool TempcatXactModified = false;

/*
 * Set when the session's set of dependency edges changed and must be
 * re-published to the shared-memory registry at the next commit.  Readers
 * that received their rows via deserialization never set it.
 */
static bool TempcatPublishPending = false;
static bool TempcatRegistryExitHookRegistered = false;

/* True while tempcat_deserialize() rebuilds state received from the writer. */
static bool TempcatDeserializing = false;

/*
 * TupleDesc copies of the catalogs that received virtual rows, captured
 * at insert time: the commit-time sync runs after the transaction state
 * is already TRANS_DEFAULT, where relations cannot be opened anymore
 * (relation_open asserts IsTransactionState()).  hasoid records whether
 * the catalog's first column is the row's OID, which PG12 stores as a
 * regular attribute.
 */
typedef struct TempcatDescCacheEntry
{
	Oid			relid;
	bool		hasoid;
	TupleDesc	desc;
} TempcatDescCacheEntry;

static TempcatDescCacheEntry TempcatDescCache[128];
static int		TempcatDescCacheLen = 0;

static void
TempcatDescCacheInsert(Relation rel)
{
	TupleDesc	desc;
	Form_pg_attribute attr0;
	MemoryContext oldctx;
	int			i;

	for (i = 0; i < TempcatDescCacheLen; i++)
		if (TempcatDescCache[i].relid == RelationGetRelid(rel))
			return;

	/* The cache is only an accelerator: skip when full. */
	if (TempcatDescCacheLen >= (int) lengthof(TempcatDescCache))
		return;

	oldctx = MemoryContextSwitchTo(TopMemoryContext);
	desc = CreateTupleDescCopy(RelationGetDescr(rel));
	MemoryContextSwitchTo(oldctx);

	attr0 = TupleDescAttr(desc, 0);
	TempcatDescCache[TempcatDescCacheLen].relid = RelationGetRelid(rel);
	TempcatDescCache[TempcatDescCacheLen].hasoid =
		(attr0->attnum == 1 && attr0->atttypid == OIDOID &&
		 namestrcmp(&attr0->attname, "oid") == 0);
	TempcatDescCache[TempcatDescCacheLen].desc = desc;
	TempcatDescCacheLen++;
}

static TupleDesc
TempcatDescCacheLookup(Oid relid, bool *hasoid)
{
	int			i;

	for (i = 0; i < TempcatDescCacheLen; i++)
	{
		if (TempcatDescCache[i].relid == relid)
		{
			*hasoid = TempcatDescCache[i].hasoid;
			return TempcatDescCache[i].desc;
		}
	}

	*hasoid = false;
	return NULL;
}

/*
 * Called by the OID allocator (GetNewOidWithIndex) for the candidate OID
 * of a virtual catalog row: reserve it cluster-wide immediately, and mark
 * the registry state as pending so the next commit/abort regenerates it
 * from the committed snapshot.  Returns false when the OID is taken.
 */
bool
tempcat_note_reserved_oid(Oid oid)
{
	if (!tempcat_registry_reserve_oid(oid))
		return false;

	TempcatPublishPending = true;
	return true;
}

/*
 * Fetch a NOT NULL attribute; a virtual pg_depend/pg_shdepend row with a
 * NULL there is a bug, not a data condition.
 */
static Datum
TempcatGetAttrNotNull(HeapTuple tup, int attnum, TupleDesc tupDesc)
{
	bool		isnull;
	Datum		datum = heap_getattr(tup, attnum, tupDesc, &isnull);

	Assert(!isnull);
	return datum;
}

/*
 * Rebuild this session's dependency edges from the committed (root)
 * snapshot and publish them to the shared-memory registry, replacing the
 * previous set.  Runs at commit of a transaction that wrote pg_depend or
 * pg_shdepend rows into tempcat, so uncommitted and rolled-back edges are
 * never published.
 */
static void
TempcatRegistrySyncFromCommitted(void)
{
	TempcatSnapshot snapshot = CurrentTempcatSnapshotPrivate;
	TempcatDepEdge *edges = NULL;
	int			nedges = 0;
	int			maxedges = 0;
	Oid		   *oids = NULL;
	int			noids = 0;
	int			maxoids = 0;
	TransactionId minFrozen = InvalidTransactionId;
	TransactionId minMxid = InvalidTransactionId;
	dlist_iter	iter;

	if (!TempcatRegistryExitHookRegistered)
	{
		/* The unpublish needs a live PGPROC for its LWLock. */
		before_shmem_exit(tempcat_registry_unpublish_on_exit, 0);
		TempcatRegistryExitHookRegistered = true;
	}

	if (snapshot != NULL)
	{
		dlist_foreach(iter, &snapshot->relationData)
		{
			TempcatSnapshotRelationData *entry =
				dlist_container(TempcatSnapshotRelationData, node, iter.cur);
			TupleDesc	tupDesc;
			bool		hasoid;
			bool		is_edge_catalog;
			Oid			dbid;
			dlist_iter	tupIter;
		bool		is_relation_catalog;

			if (entry->relid == DependRelationId)
			{
				is_edge_catalog = true;
				dbid = MyDatabaseId;
			}
			else if (entry->relid == SharedDependRelationId)
			{
				is_edge_catalog = true;
				dbid = InvalidOid;	/* pg_shdepend is cluster-wide */
			}
			else if (entry->relid == InheritsRelationId)
			{
				is_edge_catalog = true;
				dbid = MyDatabaseId;
			}
			else
			{
				/* Other catalogs contribute their OIDs only. */
				is_edge_catalog = false;
				dbid = InvalidOid;
			}

			is_relation_catalog = (entry->relid == RelationRelationId);

			/*
			 * All rows have a cached descriptor, deserialized ones
			 * included.  Deserialized state never reaches this publish
			 * path: pure readers never set TempcatPublishPending.
			 */
			tupDesc = TempcatDescCacheLookup(entry->relid, &hasoid);
			if (tupDesc == NULL)
				continue;

			dlist_foreach(tupIter, &entry->tuples)
			{
				DListHeapTuple *dlist_tup = (DListHeapTuple *) tupIter.cur;
				HeapTuple	tup = dlist_tup->tup;
				TempcatDepEdge *edge;

				if (hasoid)
				{
					Datum		oiddatum;
					bool		isnull;

					oiddatum = heap_getattr(tup, 1, tupDesc, &isnull);
					Assert(!isnull);

					if (noids >= maxoids)
					{
						maxoids = (maxoids == 0) ? 32 : maxoids * 2;
						if (oids == NULL)
							oids = palloc(maxoids * sizeof(Oid));
						else
							oids = repalloc(oids, maxoids * sizeof(Oid));
					}
					oids[noids++] = DatumGetObjectId(oiddatum);
				}

				/*
				 * The relfrozenxid/relminmxid minimum mirrors what
				 * vac_update_datfrozenxid() computes from on-disk
				 * pg_class rows, non-normal ids skipped.
				 */
				if (is_relation_catalog)
				{
					TransactionId relfrozenxid =
						DatumGetTransactionId(TempcatGetAttrNotNull(tup,
												Anum_pg_class_relfrozenxid,
												tupDesc));
					TransactionId relminmxid =
						DatumGetTransactionId(TempcatGetAttrNotNull(tup,
												Anum_pg_class_relminmxid,
												tupDesc));

					if (TransactionIdIsNormal(relfrozenxid) &&
						(!TransactionIdIsNormal(minFrozen) ||
						 TransactionIdPrecedes(relfrozenxid, minFrozen)))
						minFrozen = relfrozenxid;

					if (TransactionIdIsNormal(relminmxid) &&
						(!TransactionIdIsNormal(minMxid) ||
						 TransactionIdPrecedes(relminmxid, minMxid)))
						minMxid = relminmxid;
				}

				if (!is_edge_catalog)
					continue;

				if (nedges >= maxedges)
				{
					maxedges = (maxedges == 0) ? 32 : maxedges * 2;
					if (edges == NULL)
						edges = palloc(maxedges * sizeof(TempcatDepEdge));
					else
						edges = repalloc(edges, maxedges * sizeof(TempcatDepEdge));
				}
				edge = &edges[nedges++];

				edge->dbid = dbid;
				edge->pgprocno = 0;	/* filled in by the publisher */
				edge->pid = 0;

				if (entry->relid == DependRelationId)
				{
					edge->classid = DatumGetObjectId(TempcatGetAttrNotNull(tup, Anum_pg_depend_classid, tupDesc));
					edge->objid = DatumGetObjectId(TempcatGetAttrNotNull(tup, Anum_pg_depend_objid, tupDesc));
					edge->objsubid = DatumGetInt32(TempcatGetAttrNotNull(tup, Anum_pg_depend_objsubid, tupDesc));
					edge->refclassid = DatumGetObjectId(TempcatGetAttrNotNull(tup, Anum_pg_depend_refclassid, tupDesc));
					edge->refobjid = DatumGetObjectId(TempcatGetAttrNotNull(tup, Anum_pg_depend_refobjid, tupDesc));
					edge->refobjsubid = DatumGetInt32(TempcatGetAttrNotNull(tup, Anum_pg_depend_refobjsubid, tupDesc));
					edge->deptype = DatumGetChar(TempcatGetAttrNotNull(tup, Anum_pg_depend_deptype, tupDesc));
				}
				else if (entry->relid == SharedDependRelationId)
				{
					edge->classid = DatumGetObjectId(TempcatGetAttrNotNull(tup, Anum_pg_shdepend_classid, tupDesc));
					edge->objid = DatumGetObjectId(TempcatGetAttrNotNull(tup, Anum_pg_shdepend_objid, tupDesc));
					edge->objsubid = DatumGetInt32(TempcatGetAttrNotNull(tup, Anum_pg_shdepend_objsubid, tupDesc));
					edge->refclassid = DatumGetObjectId(TempcatGetAttrNotNull(tup, Anum_pg_shdepend_refclassid, tupDesc));
					edge->refobjid = DatumGetObjectId(TempcatGetAttrNotNull(tup, Anum_pg_shdepend_refobjid, tupDesc));
					edge->refobjsubid = 0;	/* pg_shdepend has no refobjsubid */
					edge->deptype = DatumGetChar(TempcatGetAttrNotNull(tup, Anum_pg_shdepend_deptype, tupDesc));
				}
				else
				{
					/* Plain inheritance records no pg_depend row. */
					edge->classid = RelationRelationId;
					edge->objid = DatumGetObjectId(TempcatGetAttrNotNull(tup, Anum_pg_inherits_inhrelid, tupDesc));
					edge->objsubid = 0;
					edge->refclassid = RelationRelationId;
					edge->refobjid = DatumGetObjectId(TempcatGetAttrNotNull(tup, Anum_pg_inherits_inhparent, tupDesc));
					edge->refobjsubid = 0;
					edge->deptype = DEPENDENCY_AUTO;
				}
			}
		}
	}

	tempcat_registry_publish(nedges, edges, noids, oids);
	tempcat_registry_publish_floor(minFrozen, minMxid);

	if (edges != NULL)
		pfree(edges);
	if (oids != NULL)
		pfree(oids);
}

/*****************************************************************************
							UTILITY PROCEDURES
 *****************************************************************************/

/*
 * Get memory context for storing virtual catalog. Create one if necessary.
 */
static MemoryContext
GetLocalMemoryContext(void)
{
	if (!PointerIsValid(LocalMemoryContextPrivate))
	{
		LocalMemoryContextPrivate = AllocSetContextCreate(TopMemoryContext,
														  "Virtual catalog memory context",
														  ALLOCSET_DEFAULT_MINSIZE,
														  ALLOCSET_DEFAULT_INITSIZE,
														  ALLOCSET_DEFAULT_MAXSIZE);
	}

	return LocalMemoryContextPrivate;
}

/*
 * Generate unique virtual ItemPointer
 */
static ItemPointerData
GenTempcatItemPointerData(void)
{
	ItemPointerData res;

	BlockIdSet(&(res.ip_blkid), CurrentTempcatBlockId);
	res.ip_posid = CurrentTempcatOffset | TEMPCAT_ITEM_POINTER_BIT;

	CurrentTempcatOffset++;

	if (CurrentTempcatOffset > MaxHeapTuplesPerPage)
	{
		CurrentTempcatOffset = 1;
		CurrentTempcatBlockId++;

#ifdef TEMPCAT_DEBUG
		elog(NOTICE, "TEMPCAT: GenTempcatItemPointerData, CurrentTempcatOffset > MaxHeapTuplesPerPage (%d), new values - CurrentTempcatOffset = %d, CurrentTempcatBlockId = %d",
		  MaxHeapTuplesPerPage, CurrentTempcatOffset, CurrentTempcatBlockId);
#endif
	}

	return res;
}

/*
 * Free single DListHeapTuple
 */
static void
DListHeapTupleFree(DListHeapTuple *tup)
{
	heap_freetuple(tup->tup);
	pfree(tup);
}

/*
 * Free list of DListHeapTuple's
 */
static void
TempcatDListFree(dlist_head *head)
{
	while (!dlist_is_empty(head))
	{
		DListHeapTuple *dlist_tup = (DListHeapTuple *) dlist_pop_head_node(head);

		DListHeapTupleFree(dlist_tup);
	}
}

/*
 * Mark the current command id as "used".
 *
 * tempcat mutates the (virtual) catalog and registers cache invalidation
 * messages via CacheInvalidateHeapTuple(), but it never writes a real heap
 * tuple, so unlike heap_insert()/heap_update()/heap_delete() it never calls
 * GetCurrentCommandId(true).  CommandCounterIncrement() only flushes pending
 * local invalidation messages (via AtCCI_LocalCache) when the command id has
 * been "used"; otherwise those invalidations linger and stale catcache
 * entries (notably negative entries) survive into later commands.
 */
static inline void
tempcat_mark_command_id_used(void)
{
	(void) GetCurrentCommandId(true);
}

/*
 * Create a new empty snapshot.
 */
static TempcatSnapshot
TempcatSnapshotCreateEmpty(void)
{
	return MemoryContextAllocZero(GetLocalMemoryContext(), sizeof(TempcatSnapshotData));
}

/*
 * Create a snapshot copy.
 */
static TempcatSnapshot
TempcatSnapshotCopy(TempcatSnapshot src)
{
	dlist_iter	iter;
	MemoryContext oldctx;
	TempcatSnapshot dst = TempcatSnapshotCreateEmpty();

	oldctx = MemoryContextSwitchTo(GetLocalMemoryContext());

	dlist_foreach(iter, &src->relationData)
	{
		TempcatSnapshotRelationData *src_rel = dlist_container(TempcatSnapshotRelationData, node, iter.cur);
		TempcatSnapshotRelationData *dst_rel = palloc(sizeof(TempcatSnapshotRelationData));
		dlist_iter tup_iter;

		dst_rel->relid = src_rel->relid;
		dst_rel->tuples_num = src_rel->tuples_num;
		dlist_init(&dst_rel->tuples);

		dlist_foreach(tup_iter, &src_rel->tuples)
		{
			DListHeapTuple *src_dlist_tup = (DListHeapTuple *) tup_iter.cur;
			DListHeapTuple *dst_dlist_tup = palloc(sizeof(DListHeapTuple));

			dst_dlist_tup->tup = heap_copytuple(src_dlist_tup->tup);
			dlist_push_tail(&dst_rel->tuples, &dst_dlist_tup->node);
		}

		dlist_push_tail(&dst->relationData, &dst_rel->node);
	}

	MemoryContextSwitchTo(oldctx);
	return dst;
}

/*
 * Free snapshot.
 */
static void
TempcatSnapshotFree(TempcatSnapshot tempcat_snapshot)
{
	dlist_mutable_iter iter;

	dlist_foreach_modify(iter, &tempcat_snapshot->relationData)
	{
		TempcatSnapshotRelationData *rel_entry =
			dlist_container(TempcatSnapshotRelationData, node, iter.cur);

		TempcatDListFree(&rel_entry->tuples);
		pfree(rel_entry);
	}

	pfree(tempcat_snapshot);
}

/*
 * Clear all relation data from a snapshot without freeing the snapshot itself.
 */
static void
TempcatSnapshotClear(TempcatSnapshot tempcat_snapshot)
{
	dlist_mutable_iter iter;

	dlist_foreach_modify(iter, &tempcat_snapshot->relationData)
	{
		TempcatSnapshotRelationData *rel_entry =
			dlist_container(TempcatSnapshotRelationData, node, iter.cur);

		TempcatDListFree(&rel_entry->tuples);
		pfree(rel_entry);
	}
	dlist_init(&tempcat_snapshot->relationData);
}

/*
 * Get current snapshot. Create one if necessary.
 */
static TempcatSnapshot
TempcatSnapshotGetCurrent(void)
{
	if (!PointerIsValid(CurrentTempcatSnapshotPrivate))
		CurrentTempcatSnapshotPrivate = TempcatSnapshotCreateEmpty();

	return CurrentTempcatSnapshotPrivate;
}

/*
 * Places a snapshot on top of snapshots stack. Placed snapshot becomes
 * current.
 */
static inline void
TempcatSnapshotPushBack(TempcatSnapshot tempcat_snapshot)
{
	tempcat_snapshot->prev = TempcatSnapshotGetCurrent();
	CurrentTempcatSnapshotPrivate = tempcat_snapshot;
}

/*
 * Removes snapshot from top of snapshots stack.
 *
 * Returns valid TempcatSnapshot or NULL if only root snapshot left.
 */
static TempcatSnapshot
TempcatSnapshotPopBack(void)
{
	TempcatSnapshot curr = TempcatSnapshotGetCurrent();

	if (TempcatSnapshotIsRoot(curr))
		return NULL;

	CurrentTempcatSnapshotPrivate = curr->prev;
	curr->prev = NULL;
	return curr;
}

/*
 * Creates a copy of current snapshot and places it on top of snapshots stack.
 * This copy becomes current snapshot.
 */
static void
TempcatSnapshotCreate(void)
{
	TempcatSnapshot src = TempcatSnapshotGetCurrent();
	TempcatSnapshot dst = TempcatSnapshotCopy(src);

	TempcatSnapshotPushBack(dst);
}

/*
 * Makes given snapshot a root one.
 */
static void
TempcatSnapshotPushFront(TempcatSnapshot tempcat_snapshot)
{
	TempcatSnapshot temp = TempcatSnapshotGetCurrent();

	while (!TempcatSnapshotIsRoot(temp))
		temp = temp->prev;

	temp->prev = tempcat_snapshot;
	tempcat_snapshot->prev = NULL;
}

/*****************************************************************************
						MAIN PROCEDURES
 *****************************************************************************/

/*
 * Whether the current transaction changed virtual catalog rows (see
 * TempcatXactModified).  Reported by a QE in the ReadyForQuery 'x'
 * message next to TransactionWroteWalForPermanentRel().
 */
bool
tempcat_xact_modified(void)
{
	return TempcatXactModified;
}

void
tempcat_reset_xact_modified(void)
{
	TempcatXactModified = false;
}

/*
 * Make preparations related to virtual catalog on transaction begin.
 *
 * NB: There could be already a transaction in progress.
 */
void
tempcat_begin_transaction(void)
{
#ifdef TEMPCAT_DEBUG
	elog(NOTICE, "TEMPCAT: tempcat_begin_transaction, transaction is already in progress: %u",
		 TempcatTransactionInProgress());
#endif

	if (TempcatTransactionInProgress())
		return;

	/* begin transaction */
	TempcatSnapshotCreate();
	Assert(TempcatTransactionInProgress());
}

/*
 * Discard every snapshot above the root one, leaving no transaction in
 * progress.  Tolerates an already unwound stack.
 */
static bool TempcatSnapshotHasEntries(TempcatSnapshot snapshot);

static void
TempcatSnapshotUnwind(void)
{
	TempcatSnapshot tempcat_snapshot;

	while ((tempcat_snapshot = TempcatSnapshotPopBack()) != NULL)
		TempcatSnapshotFree(tempcat_snapshot);

	Assert(!TempcatTransactionInProgress());

	/*
	 * Nothing here marks the state for re-serialization: unwinding only
	 * returns to the last committed state, which is what was serialized.
	 * Rows are marked where they change (tempcat_insert/update/delete and
	 * tempcat_deserialize); marking here as well would re-serialize an
	 * unchanged catalog on every statement of a session that holds rows,
	 * bumping the version and forcing every reader gang to deserialize
	 * again for no reason.
	 */
}

static bool
TempcatSnapshotHasEntries(TempcatSnapshot snapshot)
{
	dlist_iter	iter;

	dlist_foreach(iter, &snapshot->relationData)
	{
		TempcatSnapshotRelationData *entry =
			dlist_container(TempcatSnapshotRelationData, node, iter.cur);

		if (entry->tuples_num > 0)
			return true;
	}

	return false;
}

/*
 * Perform actions related to virtual catalog on transaction commit.
 */
void
tempcat_end_transaction(void)
{
#ifdef TEMPCAT_DEBUG
	elog(NOTICE, "TEMPCAT: tempcat_end_transaction, transaction is in progress: %u",
		 TempcatTransactionInProgress());
#endif

	if (!TempcatTransactionInProgress())
		return;

	/* Commit transaction. 1) Save top snapshot to the bottom of the stack. */
	TempcatSnapshotPushFront(TempcatSnapshotPopBack());
	/* 2) get rid of all snapshots except the root one */
	TempcatSnapshotUnwind();

	/*
	 * 3) The committed dependency edges of this session's temporary objects
	 * changed: re-publish them where every session can see them.
	 */
	if (TempcatPublishPending)
	{
		TempcatRegistrySyncFromCommitted();
		TempcatPublishPending = false;
	}
}

/*
 * Perform actions related to virtual catalog on transaction abort.
 *
 * NB: There could be in fact no transaction running.  AbortTransaction() is
 * reached even when StartTransaction() threw before tempcat_begin_transaction()
 * ran (see the TRANS_START handling in AbortCurrentTransaction() and
 * AbortOutOfAnyTransaction()), and it may run twice for the same transaction.
 * Like the other end-of-xact callbacks, this one has to cope with that.
 */
void
tempcat_abort_transaction(void)
{
#ifdef TEMPCAT_DEBUG
	elog(NOTICE, "TEMPCAT: tempcat_abort_transaction, transaction is in progress: %u",
		 TempcatTransactionInProgress());
#endif

	TempcatSnapshotUnwind();

	/*
	 * Roll back the registry state to the committed snapshot: OIDs
	 * reserved by aborted allocations must stop blocking the allocator.
	 * The uncommitted edges were never published, so this only shrinks
	 * the OID set.
	 */
	if (TempcatPublishPending)
	{
		TempcatRegistrySyncFromCommitted();
		TempcatPublishPending = false;
	}
}

/*
 * Refuse creating a temp object inside a REPEATABLE READ transaction: reader
 * gangs of such a transaction never pick up catalog rows published after it
 * started, so the object would be invisible to its own later statements.
 * Only the coordinator decides (see DefineRelation).
 */
void
tempcat_check_rr_create(void)
{
	if (enable_temp_memory_catalog &&
		XactIsoLevel >= XACT_REPEATABLE_READ &&
		IsTransactionBlock())
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot create a temporary table in a REPEATABLE READ transaction when gp_enable_temp_memory_catalog is on"),
				 errhint("Create the object outside the transaction, or set gp_enable_temp_memory_catalog = off.")));
}

/* Drop all local virtual rows (a retargeted pooled reader must not keep the
 * previous session's state). */
void
tempcat_reader_reset(void)
{
	tempcat_deserialize(0, NULL);
}

bool
tempcat_has_state(void)
{
	return !tempcat_is_empty() ||
		TempcatSnapshotHasEntries(TempcatSnapshotGetCurrent());
}

/*
 * Perform actions related to virtual catalog on transaction prepare.
 *
 * The changes are neither committed nor discarded yet: the distributed
 * transaction's outcome is still open.  Park them, leaving the root
 * (pre-transaction state) visible, until the matching COMMIT/ROLLBACK
 * PREPARED decides via tempcat_finish_prepared_transaction().
 */
void
tempcat_prepare_transaction(void)
{
	TempcatSnapshot snapshot;

	Assert(TempcatTransactionInProgress());

	/* The user-PREPARE refusal runs early in PrepareTransaction(), before
	 * anything is written. */
	snapshot = TempcatSnapshotPopBack();

	/* PrepareTransaction() asserts s->parent == NULL: no subtransaction
	 * snapshots may remain below the parked one. */
	Assert(!TempcatTransactionInProgress());

	/* Only possible when the outcome of a previous prepare never reached
	 * this backend; its changes are then undecidable here. */
	if (PendingPreparedSnapshot != NULL)
		TempcatSnapshotFree(PendingPreparedSnapshot);
	PendingPreparedSnapshot = snapshot;
}

/*
 * Perform actions related to virtual catalog when a prepared transaction is
 * finished in this backend: publish the parked changes on COMMIT PREPARED,
 * discard them on ROLLBACK PREPARED.
 */
void
tempcat_finish_prepared_transaction(bool isCommit)
{
	TempcatSnapshot pending = PendingPreparedSnapshot;
	TempcatSnapshot wrapper;

	PendingPreparedSnapshot = NULL;

	if (pending == NULL)
		return;

	if (!isCommit)
	{
		TempcatSnapshotFree(pending);
		return;
	}

	/*
	 * Give the parked snapshot to the transaction wrapping this statement
	 * (it began before FinishPreparedTransaction() ran), so its commit
	 * publishes the prepared state through tempcat_end_transaction().
	 */
	wrapper = TempcatSnapshotPopBack();
	Assert(PointerIsValid(wrapper));
	TempcatSnapshotFree(wrapper);

	TempcatSnapshotPushBack(pending);

	/*
	 * The prepared state was parked in backend memory, not produced by
	 * tempcat_insert() in this transaction, so nothing else marked it:
	 * mark here, or readers keep the pre-transaction catalog forever.
	 */
	TempcatDirtyFlag = true;
}

/*
 * Perform actions related to virtual catalog on subtransaction begin
 * (StartSubTransaction).  Push a snapshot copy so that we have a rollback
 * boundary for the subtransaction.
 *
 * Both user savepoints (SAVEPOINT) and internal subtransactions
 * (BeginInternalSubTransaction) reach StartSubTransaction, so this single
 * hook covers both.  Savepoint names are irrelevant: ROLLBACK TO / RELEASE
 * unwind the subtransaction stack one level at a time through
 * tempcat_abort_subtransaction / tempcat_commit_subtransaction.
 */
void
tempcat_begin_subtransaction(void)
{
	if (!TempcatTransactionInProgress())
		return;

#ifdef TEMPCAT_DEBUG
	elog(NOTICE, "TEMPCAT: tempcat_begin_subtransaction");
#endif

	TempcatSnapshotCreate();
}

/*
 * Perform actions related to virtual catalog on subtransaction commit
 * (CommitSubTransaction).  Keep the current (committed) changes and remove the
 * rollback boundary snapshot underneath.
 */
void
tempcat_commit_subtransaction(void)
{
	TempcatSnapshot working;

	if (!TempcatTransactionInProgress())
		return;

#ifdef TEMPCAT_DEBUG
	elog(NOTICE, "TEMPCAT: tempcat_commit_subtransaction");
#endif

	/* Detach the current working snapshot. */
	working = TempcatSnapshotPopBack();
	Assert(PointerIsValid(working));

	/* Free the rollback boundary snapshot. */
	TempcatSnapshotFree(TempcatSnapshotPopBack());

	/* Restore the working snapshot on top. */
	TempcatSnapshotPushBack(working);
}

/*
 * Perform actions related to virtual catalog on subtransaction abort
 * (AbortSubTransaction).  Discard changes made in the subtransaction by
 * freeing the current snapshot; the previous snapshot becomes current again.
 */
void
tempcat_abort_subtransaction(void)
{
	TempcatSnapshot snapshot;

	if (!TempcatTransactionInProgress())
		return;

#ifdef TEMPCAT_DEBUG
	elog(NOTICE, "TEMPCAT: tempcat_abort_subtransaction");
#endif

	/* Aborting returns to the parent state, which is what was
	 * serialized; rows that the subtransaction wrote already marked the
	 * state, and re-serializing identical content would only bump the
	 * version and force readers to deserialize it again. */
	snapshot = TempcatSnapshotPopBack();
	TempcatSnapshotFree(snapshot);
}

static TempcatSnapshotRelationData *
find_relation_entry(TempcatSnapshot snapshot, Relation rel)
{
	dlist_iter iter;

	dlist_foreach(iter, &snapshot->relationData)
	{
		TempcatSnapshotRelationData *entry = dlist_container(TempcatSnapshotRelationData, node, iter.cur);

		if (entry->relid == rel->rd_rel->oid)
			return entry;
	}
	return NULL;
}

static TempcatSnapshotRelationData *
find_or_create_relation_entry(TempcatSnapshot snapshot, Relation rel)
{
	TempcatSnapshotRelationData *entry = find_relation_entry(snapshot, rel);

	if (entry == NULL)
	{
		entry = palloc(sizeof(TempcatSnapshotRelationData));
		entry->relid = rel->rd_rel->oid;
		dlist_init(&entry->tuples);
		entry->tuples_num = 0;
		dlist_push_tail(&snapshot->relationData, &entry->node);
	}
	return entry;
}

bool
tempcat_is_fetched(TempCatScanData* scan)
{
	return scan && scan->inmem_tuplist_init_done && !scan->scan_finish_returned;
}

/*
 * Does the current tempcat snapshot hold any virtual rows for this relation?
 */
bool
tempcat_relation_has_entries(Relation rel)
{
	TempcatSnapshotRelationData *entry;

	entry = find_relation_entry(TempcatSnapshotGetCurrent(), rel);
	return entry != NULL && entry->tuples_num > 0;
}

/*
 * Does a catalog row identified by a single-OID syscache live in the
 * in-memory catalog?  The row's item pointer carries the marker.
 */
static bool
tempcat_catalog_tuple_is_virtual(int cacheId, Oid oid)
{
	HeapTuple	tup = SearchSysCache1(cacheId, ObjectIdGetDatum(oid));
	bool		result = false;

	if (HeapTupleIsValid(tup))
	{
		result = IsTempcatItemPointer(&tup->t_self);
		ReleaseSysCache(tup);
	}

	return result;
}

/*
 * Does the relation's metadata live in the in-memory catalog?  A temp table
 * created while the GUC was off keeps its rows on disk: routing its later
 * DDL into tempcat would mix the two.  The pg_class row's item pointer tells
 * which side owns the relation.
 */
bool
tempcat_relation_is_virtual(Oid relid)
{
	return tempcat_catalog_tuple_is_virtual(RELOID, relid);
}

/*
 * Same for a type: a temp table's composite and array types have their
 * pg_type rows in the in-memory catalog.
 */
bool
tempcat_type_is_virtual(Oid typoid)
{
	return tempcat_catalog_tuple_is_virtual(TYPEOID, typoid);
}

/*
 * Insert a tuple. Basically heap_insert implementation for virtual tuples.
 * Returns true if tuple was inserted, false otherwise.
 */
void
tempcat_insert(Relation relation, HeapTuple htup)
{
	TempcatSnapshot tempcat_snapshot;
	MemoryContext oldctx;
	DListHeapTuple *dlist_tup;
	TempcatSnapshotRelationData *relation_entry;

	/* gp_fastsequence rows must never become virtual */
	Assert(RelationGetRelid(relation) != FastSequenceRelationId);

	tempcat_snapshot = TempcatSnapshotGetCurrent();

	oldctx = MemoryContextSwitchTo(GetLocalMemoryContext());
	htup->t_self = GenTempcatItemPointerData();
	htup->t_data->t_ctid = htup->t_self;
	dlist_tup = palloc(sizeof(DListHeapTuple));
	dlist_tup->tup = heap_copytuple(htup);

	relation_entry = find_or_create_relation_entry(tempcat_snapshot, relation);
	MemoryContextSwitchTo(oldctx);

	dlist_push_tail(&relation_entry->tuples,
					&dlist_tup->node);
	relation_entry->tuples_num++;

#ifdef TEMPCAT_DEBUG
	elog(NOTICE, "TEMPCAT: tempcat_insert, dlist_tup->tup->t_self = %08X/%04X, oid = %d, inmemory tuples num = %d, heaptup oid = %d, relation relid = %d",
		 BlockIdGetBlockNumber(&dlist_tup->tup->t_self.ip_blkid),
		 dlist_tup->tup->t_self.ip_posid, HeapTupleGetOid(dlist_tup->tup),
		 relation_entry->tuples_num,
		 HeapTupleGetOid(htup), RelationGetRelid(relation)
		);
#endif

	/* Invalidate syscache */
	CacheInvalidateHeapTuple(relation, dlist_tup->tup, NULL);
	tempcat_mark_command_id_used();
	TempcatDirtyFlag = true;
	/* Rows that arrive by deserialization change nothing that a commit
	 * of this backend would have to undo on the other segments. */
	if (!TempcatDeserializing)
		TempcatXactModified = true;

	TempcatDescCacheInsert(relation);

	/*
	 * Rows of these catalogs feed the shared-memory registry; deserialized
	 * rows belong to the publishing session and must not be republished.
	 */
	if (!TempcatDeserializing &&
		(RelationGetRelid(relation) == DependRelationId ||
		 RelationGetRelid(relation) == SharedDependRelationId ||
		 RelationGetRelid(relation) == InheritsRelationId))
		TempcatPublishPending = true;
}

/*
 * Delete tuple. Basically heap_delete implementation for virtual tuples.
 */
void
tempcat_delete(Relation relation, ItemPointer tid)
{
	TempcatSnapshot tempcat_snapshot;
	dlist_iter	iter;
	TempcatSnapshotRelationData *relation_entry;

	if (!IsTempcatItemPointer(tid))
		elog(ERROR, "TEMPCAT: attempt to delete an on-disk tuple through the in-memory catalog");

	tempcat_snapshot = TempcatSnapshotGetCurrent();
	relation_entry = find_relation_entry(tempcat_snapshot, relation);
	if (relation_entry == NULL)
		elog(ERROR, "TEMPCAT: relation entry not found during delete");

	dlist_foreach(iter, &relation_entry->tuples)
	{
		DListHeapTuple *dlist_tup = (DListHeapTuple *) iter.cur;

		if (ItemPointerEquals(&dlist_tup->tup->t_self, tid))
		{

			/* Invalidate syscache */
			CacheInvalidateHeapTuple(relation, dlist_tup->tup, NULL);
			tempcat_mark_command_id_used();

			dlist_delete(&dlist_tup->node);
			DListHeapTupleFree(dlist_tup);
			relation_entry->tuples_num--;

#ifdef TEMPCAT_DEBUG
			elog(NOTICE, "TEMPCAT: tempcat_delete, tid = %08X/%04X - entry found and deleted, tuples_num = %d, rd_id = %d",
				 BlockIdGetBlockNumber(&tid->ip_blkid), tid->ip_posid,
				 relation_entry->tuples_num, relation->rd_id
				);
#endif

			TempcatDirtyFlag = true;
			TempcatXactModified = true;
			if (RelationGetRelid(relation) == DependRelationId ||
				RelationGetRelid(relation) == SharedDependRelationId ||
				RelationGetRelid(relation) == InheritsRelationId)
				TempcatPublishPending = true;
			return;
		}
	}

	elog(ERROR, "TEMPCAT: in-memory tuple not found during delete");
}

void
tempcat_update_inplace(Relation relation, HeapTuple htup)
{
	tempcat_update(relation, &htup->t_self, htup);
}

/*
 * Update tuple. Basically heap_update implementation for virtual tuples.
 * Returns true if tuple was updated, false otherwise.
 */
void
tempcat_update(Relation relation, ItemPointer otid, HeapTuple newtup)
{
	TempcatSnapshot tempcat_snapshot;
	dlist_iter	iter;
	TempcatSnapshotRelationData *relation_entry;

	if (!IsTempcatItemPointer(otid))
		elog(ERROR, "TEMPCAT: attempt to update an on-disk tuple through the in-memory catalog");

#ifdef TEMPCAT_DEBUG
	elog(NOTICE, "TEMPCAT: tempcat_update, looking for otid = %08X/%04X",
		 BlockIdGetBlockNumber(&otid->ip_blkid), otid->ip_posid);
#endif

	tempcat_snapshot = TempcatSnapshotGetCurrent();

	relation_entry = find_relation_entry(tempcat_snapshot, relation);
	if (relation_entry == NULL)
		elog(ERROR, "TEMPCAT: relation entry not found during update");

	dlist_foreach(iter, &relation_entry->tuples)
	{
		DListHeapTuple *dlist_tup = (DListHeapTuple *) iter.cur;

		if (ItemPointerEquals(&dlist_tup->tup->t_self, otid))
		{
			MemoryContext oldctx = MemoryContextSwitchTo(GetLocalMemoryContext());

			/* Invalidate syscache */
			CacheInvalidateHeapTuple(relation, dlist_tup->tup, newtup);
			tempcat_mark_command_id_used();
			heap_freetuple(dlist_tup->tup);
			newtup->t_self = GenTempcatItemPointerData();
			newtup->t_data->t_ctid = newtup->t_self;
			dlist_tup->tup = heap_copytuple(newtup);
			MemoryContextSwitchTo(oldctx);


#ifdef TEMPCAT_DEBUG
			elog(NOTICE, "TEMPCAT: tempcat_update - entry found and updated, newtup->t_self = %08X/%04X, oid = %d, tuples_num = %d",
				 BlockIdGetBlockNumber(&newtup->t_self.ip_blkid), newtup->t_self.ip_posid,
				 HeapTupleGetOid(dlist_tup->tup),
				 relation_entry->tuples_num);
#endif
			/*
			 * Rows of these catalogs feed the shared-memory registry;
			 * see the matching block in tempcat_insert().
			 */
			if (RelationGetRelid(relation) == DependRelationId ||
				RelationGetRelid(relation) == SharedDependRelationId ||
				RelationGetRelid(relation) == InheritsRelationId)
				TempcatPublishPending = true;

			TempcatDirtyFlag = true;
			TempcatXactModified = true;
			return;
		}
	}

	elog(ERROR, "TEMPCAT: in-memory tuple not found during update");
}

/*
 * Filter a virtual heap tuple against the scan keys and, if it matches,
 * append a copy to scan->inmem_tuplist.
 *
 * Tuples are appended in relation (insertion) order.  systable_beginscan()
 * does not promise index order to its callers - ordered catalog access uses
 * the separate systable_beginscan_ordered() API - so there is no need to sort
 * here.
 *
 * Returns:
 * true - tuple added (matched the scan keys)
 * false - tuple not added (filtered out)
 */
static bool
tempcat_index_filter_and_append_tuple(TempCatScanData *scan, HeapTuple tup)
{
	DListHeapTuple *dlist_tup;
	bool		matches;

	HeapKeyTest(tup, scan->tupdesc, scan->nkeys, scan->keyData, matches);
	if (!matches)
		return false;

	/* Using regular transaction memory context here. */
	dlist_tup = palloc(sizeof(DListHeapTuple));
	dlist_tup->tup = heap_copytuple(tup);

	dlist_push_tail(&scan->inmem_tuplist, &dlist_tup->node);

#ifdef TEMPCAT_DEBUG
	elog(NOTICE, "TEMPCAT: tempcat_index_filter_and_append_tuple scan = %p, tup oid = %d, tuple added to list",
		 scan, HeapTupleGetOid(tup));
#endif

	return true;
}

/*
 * Initialize scan for virtual catalog. Basically index_beginscan
 * implementation for virtual tuples.
 */
TempCatScanData *
tempcat_beginscan(Relation relation, int nkeys, ScanKey key)
{
	TempCatScanData *scan;
	TempcatSnapshot	tempcat_snapshot;
	TempcatSnapshotRelationData *relation_entry;

	Assert(nkeys <= TempcatIndexMaxAttributes);

	tempcat_snapshot = TempcatSnapshotGetCurrent();
	relation_entry = find_relation_entry(tempcat_snapshot, relation);
	if (!relation_entry)
		return NULL;

	/* The scan data lives in the caller's memory context. */
	scan = palloc_object(TempCatScanData);

	scan->rel = relation_entry;
	scan->tupdesc = RelationGetDescr(relation);
	scan->nkeys = nkeys;

	/*
	 * Snapshot the scan keys now, while their sk_attno still reference heap
	 * attributes.  systable_beginscan() rewrites the caller's keys to index
	 * column numbers immediately after we return, so we must not alias them.
	 */
	memcpy(scan->keyData, key, nkeys * sizeof(ScanKeyData));

	/*
	 * inmem_tuplist is initialized when tempcat_getnext is called first
	 * time. We are not doing it here because:
	 *
	 * 1) It's more efficient this way, since sometimes beginscan/rescan are
	 * called without any actual scanning
	 *
	 * 2) Sometimes scan keys are not fully initialized at beginscan time
	 *
	 * 3) We would like to filter tuples by WHERE condition ASAP, otherwise
	 * memory will be wasted on tuples that will be filtered anyway
	 */
	scan->scan_finish_returned = false;
	scan->inmem_tuplist_init_done = false;
	dlist_init(&scan->inmem_tuplist);

#ifdef TEMPCAT_DEBUG
	elog(NOTICE, "TEMPCAT: tempcat_beginscan, scan = %p, nkeys = %d",
		 scan, nkeys);
#endif

	return scan;
}

/*
 * Free scan for virtual catalog. Basically index_endscan
 * implementation for virtual tuples.
 */
void
tempcat_endscan(TempCatScanData *scan)
{
	/* Free in-memory tuples left. */
	TempcatDListFree(&scan->inmem_tuplist);

#ifdef TEMPCAT_DEBUG
	elog(NOTICE, "TEMPCAT: tempcat_endscan, scan = %p, relation relid = %u",
		 scan, scan->rel->relid);
#endif

	pfree(scan);
}

/*
 * Make sure scan->inmem_tuplist is initialized.
 */
static void
tempcat_index_make_sure_inmem_tuplist_init_done(TempCatScanData *scan)
{
	dlist_iter	iter;

	/* initialize scan->inmem_tuplist during first call */
	if (scan->inmem_tuplist_init_done)
		return;

	dlist_foreach(iter, &scan->rel->tuples)
	{
		DListHeapTuple *dlist_curr = (DListHeapTuple *) iter.cur;

		(void) tempcat_index_filter_and_append_tuple(scan, dlist_curr->tup);
	}

	scan->inmem_tuplist_init_done = true;
}

/*
 * Get next virtual tuple from a scan.
 */
HeapTuple
tempcat_getnext(TempCatScanData *scan, BufferHeapTupleTableSlot *slot)
{
	DListHeapTuple *node;
	HeapTuple	tup;

	/* Initialize scan->inmem_tuplist during first call. */
	tempcat_index_make_sure_inmem_tuplist_init_done(scan);

	if (dlist_is_empty(&scan->inmem_tuplist))
	{
		scan->scan_finish_returned = true;
		return NULL;
	}

	node = (DListHeapTuple *) dlist_pop_head_node(&scan->inmem_tuplist);
	Assert(PointerIsValid(node));

	tup = node->tup;
	pfree(node);	/* free only the list node wrapper, not the tuple */

#ifdef TEMPCAT_DEBUG
	elog(NOTICE, "TEMPCAT: tempcat_getnext, scan = %p, return tuple tid = %08X/%04X",
		 scan,
		 BlockIdGetBlockNumber(&tup->t_self.ip_blkid),
		 tup->t_self.ip_posid);
#endif

	return tup;
}

bool
tempcat_is_dirty(void)
{
	return TempcatDirtyFlag;
}

/*
 * Does the in-memory catalog hold any virtual tuples that belong to
 * temporary table metadata?
 *
 * Checks the current (topmost) snapshot.  Snapshots pushed on top of the
 * root are full copies of it plus subsequent changes, so the topmost one
 * covers everything reachable in the stack: at transaction boundaries it
 * *is* the root snapshot with the committed entries.
 *
 * The pg_temp_N namespace row always stays on disk (see
 * IsTempTableScopeFor), so it never keeps the GUC pinned here.
 *
 * A relation entry with tuples_num == 0 can remain after all its tuples
 * were deleted, so iterate over the entries instead of relying on
 * dlist_is_empty().
 *
 * Used by the gp_enable_temp_memory_catalog check hook, which must not
 * create state as a side effect, hence reading the private variable
 * directly instead of calling TempcatSnapshotGetCurrent().
 */
bool
tempcat_is_empty(void)
{
	TempcatSnapshot snapshot = CurrentTempcatSnapshotPrivate;
	dlist_iter	iter;

	if (!PointerIsValid(snapshot))
		return true;

	dlist_foreach(iter, &snapshot->relationData)
	{
		TempcatSnapshotRelationData *entry =
			dlist_container(TempcatSnapshotRelationData, node, iter.cur);

		if (entry->tuples_num > 0)
			return false;
	}

	return true;
}

void
tempcat_clear_dirty(void)
{
	TempcatDirtyFlag = false;
}

/*
 * Serialization format (pointer-free — t_data is serialized separately
 * from the HeapTupleData header since t_data is a pointer):
 *   int32   ntuples        -- number of virtual tuples that follow
 *   For each tuple:
 *     Oid     reloid       -- relation OID the tuple belongs to
 *     uint32  t_len        -- length of the tuple data (HeapTupleHeader)
 *     ItemPointerData t_self -- self pointer
 *     Oid     t_tableOid   -- table OID
 *     char    tupdata[t_len] -- raw HeapTupleHeader bytes
 */
void
tempcat_serialize(int *len, char **data)
{
	TempcatSnapshot snapshot;
	dlist_iter	rel_iter;
	StringInfoData buf;
	int32	ntuples = 0;

	snapshot = TempcatSnapshotGetCurrent();

	initStringInfo(&buf);

	appendBinaryStringInfo(&buf, (const char *) &ntuples, sizeof(int32));

	dlist_foreach(rel_iter, &snapshot->relationData)
	{
		TempcatSnapshotRelationData *rel_entry =
			dlist_container(TempcatSnapshotRelationData, node, rel_iter.cur);
		dlist_iter tup_iter;

		dlist_foreach(tup_iter, &rel_entry->tuples)
		{
			DListHeapTuple *dh = (DListHeapTuple *) tup_iter.cur;
			uint32	t_len = dh->tup->t_len;

			appendBinaryStringInfo(&buf, (const char *) &rel_entry->relid, sizeof(Oid));
			appendBinaryStringInfo(&buf, (const char *) &t_len, sizeof(uint32));
			appendBinaryStringInfo(&buf, (const char *) &dh->tup->t_self, sizeof(ItemPointerData));
			appendBinaryStringInfo(&buf, (const char *) &dh->tup->t_tableOid, sizeof(Oid));
			appendBinaryStringInfo(&buf, (const char *) dh->tup->t_data, t_len);
			ntuples++;
		}
	}

	/* Fill in ntuples at the beginning */
	memcpy(buf.data, &ntuples, sizeof(int32));

	*len = buf.len;
	*data = buf.data;
}

/*
 * Deserialize tempcat state from a buffer produced by tempcat_serialize.
 * The existing state is first cleared, then rebuilt by calling
 * tempcat_insert for each tuple.
 */
void
tempcat_deserialize(int len, const char *data)
{
	const char *end = data + len;
	const char *ptr = data;
	int32	ntuples;
	int32	i;
	Oid		last_reloid = InvalidOid;
	Relation	rel = NULL;

	TempcatDeserializing = true;

	/* Clear any existing state: pop non-root snapshots and clear the root */
	{
		TempcatSnapshot sn;
		while ((sn = TempcatSnapshotPopBack()) != NULL)
			TempcatSnapshotFree(sn);
		TempcatSnapshotClear(TempcatSnapshotGetCurrent());
	}

	if (len < (int) sizeof(int32))
	{
		TempcatDeserializing = false;
		return;
	}

	memcpy(&ntuples, ptr, sizeof(int32));
	ptr += sizeof(int32);

	for (i = 0; i < ntuples; i++)
	{
		HeapTupleData htup;
		uint32	t_len;
		Oid		reloid;

		if (ptr + sizeof(Oid) + sizeof(uint32) + sizeof(ItemPointerData) + sizeof(Oid) > end)
			break;

		memcpy(&reloid, ptr, sizeof(Oid));
		ptr += sizeof(Oid);
		memcpy(&t_len, ptr, sizeof(uint32));
		ptr += sizeof(uint32);

		/* Validate t_len before allocating */
		if (t_len > (uint32)(end - ptr))
			break;

		/* Reconstruct the HeapTupleData with a proper t_data pointer */
		htup.t_len = t_len;
		memcpy(&htup.t_self, ptr, sizeof(ItemPointerData));
		ptr += sizeof(ItemPointerData);
		memcpy(&htup.t_tableOid, ptr, sizeof(Oid));
		ptr += sizeof(Oid);
		htup.t_data = (HeapTupleHeader) palloc(t_len);
		memcpy((char *) htup.t_data, ptr, t_len);
		ptr += t_len;

		/* Relations are usually consecutive, so reopen only when the
		 * relation changes. */
		if (rel == NULL || reloid != last_reloid)
		{
			if (rel)
				relation_close(rel, AccessShareLock);
			rel = relation_open(reloid, AccessShareLock);
			last_reloid = reloid;
		}

		tempcat_insert(rel, &htup);

		pfree((void *) htup.t_data);
	}

	if (rel)
		relation_close(rel, AccessShareLock);

	TempcatDeserializing = false;
}
