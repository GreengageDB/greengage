#include <stdarg.h>
#include <stddef.h>
#include <setjmp.h>
#include "cmockery.h"

#include "../mcxt.c"

/*
 * The test links the real elog.o: an unwrapped ereport(PANIC) would abort
 * the process, while a mock returning plain false would make ereport() a
 * silent no-op.  The wrap verifies the level and re-throws into the
 * enclosing PG_CATCH().
 */
#undef PG_RE_THROW
#define PG_RE_THROW()	siglongjmp(*PG_exception_stack, 1)

static void
_ExceptionalCondition()
{
	PG_RE_THROW();
}

bool __wrap_errstart(int elevel, const char *filename, int lineno, const char *funcname, const char *domain);

bool
__wrap_errstart(int elevel, const char *filename, int lineno, const char *funcname, const char *domain)
{
	check_expected(elevel);

	return (bool) mock();
}

/* stmt must raise exactly one ereport(PANIC); fails the test if it returns */
#define ASSERT_PANICS(stmt) \
	do { \
		expect_value(__wrap_errstart, elevel, PANIC); \
		will_return_with_sideeffect(__wrap_errstart, false, &_ExceptionalCondition, NULL); \
		PG_TRY(); \
		{ \
			stmt; \
			assert_true(false); \
		} \
		PG_CATCH(); \
		{ \
		} \
		PG_END_TRY(); \
	} while (0)

/* Create a context for test allocations and switch to it */
static MemoryContext
CreateTestContext(void)
{
	MemoryContext mcxt = AllocSetContextCreate(ErrorContext,
											   "TestContext",
											   ALLOCSET_DEFAULT_MINSIZE,
											   ALLOCSET_DEFAULT_INITSIZE,
											   ALLOCSET_DEFAULT_MAXSIZE);

	MemoryContextSwitchTo(mcxt);

	return mcxt;
}

static void
test__MemoryContextContainsGenericAllocation_DoesContain(void **state)
{
	MemoryContext mcxt = AllocSetContextCreate(ErrorContext,
													 "TestContext",
													 ALLOCSET_DEFAULT_MINSIZE,
													 ALLOCSET_DEFAULT_INITSIZE,
													 ALLOCSET_DEFAULT_MAXSIZE);
	MemoryContextSwitchTo(mcxt);

	// Most common case, where pointer points to beginning of a chunk allocated
	//  in the correct context  (true positive)
	char *pointer = palloc(500);
	bool contains = MemoryContextContainsGenericAllocation(mcxt, pointer);
	assert_true(contains);

	// Make sure this also works for pointers into an offset of a chunk from
	//   the right context, and misaligned
	contains = MemoryContextContainsGenericAllocation(mcxt, pointer + 499);
	assert_true(contains);
}

static void
test__MemoryContextContainsGenericAllocation_DoesNotContainAllocationFromAnotherMemoryContext(void **state)
{
	MemoryContext mcxt = AllocSetContextCreate(ErrorContext,
													 "A memory context",
													 ALLOCSET_DEFAULT_MINSIZE,
													 ALLOCSET_DEFAULT_INITSIZE,
													 ALLOCSET_DEFAULT_MAXSIZE);
	MemoryContext another_mcxt = AllocSetContextCreate(ErrorContext,
													 "Another memory context",
													 ALLOCSET_DEFAULT_MINSIZE,
													 ALLOCSET_DEFAULT_INITSIZE,
													 ALLOCSET_DEFAULT_MAXSIZE);

	MemoryContextSwitchTo(mcxt);

	bool contains;
	void *pointer = palloc(sizeof(char));

	contains = MemoryContextContainsGenericAllocation(another_mcxt, pointer);
	assert_false(contains);
}

static void
test__MemoryContextContainsGenericAllocation_FalsePositive(void **state)
{
	MemoryContext mcxt = AllocSetContextCreate(ErrorContext,
													 "A memory context",
													 ALLOCSET_DEFAULT_MINSIZE,
													 ALLOCSET_DEFAULT_INITSIZE,
													 ALLOCSET_DEFAULT_MAXSIZE);
	MemoryContext another_mcxt = AllocSetContextCreate(ErrorContext,
													 "Another memory context",
													 ALLOCSET_DEFAULT_MINSIZE,
													 ALLOCSET_DEFAULT_INITSIZE,
													 ALLOCSET_DEFAULT_MAXSIZE);

	MemoryContextSwitchTo(another_mcxt);
	char *pointer = palloc(500);
	bool contains;

	//  With the previous MemoryContextContains() function, you could get a
	//  false positive here if the pointer points into the middle of a palloc'd
	//  region (which does happen in some window functions, such as LAG()
	//  where the pointer can point to columns within previously allocated memtuples)
	//  instead of the beginning, where the memory just before the pointer happens
	//  to match the address of the memory context.  This is rare in gpdb7, but
	//  we were seeing it happen in gpdb6 when the preceeding memory was all 0's
	pointer += 200;

	(((StandardChunkHeader *) pointer) - 1)->sharedHeader = NULL;

	// check for false positive when memory just before pointer contains
	// a null pointer -- this was happening with LAG() function in gpdb6 before
	contains = MemoryContextContainsGenericAllocation(mcxt, pointer);
	assert_false(contains);

	(((StandardChunkHeader *) pointer) - 1)->sharedHeader = another_mcxt;

	// check for a rare case of a false negative when memory just before 
	// pointer happens to contain the address of the mcxt it's looking for
	contains = MemoryContextContainsGenericAllocation(mcxt, pointer);
	assert_false(contains);
}

static void
test__MemoryContextContainsGenericAllocation_FalseNegative(void **state)
{
	MemoryContext mcxt = AllocSetContextCreate(ErrorContext,
													 "A memory context",
													 ALLOCSET_DEFAULT_MINSIZE,
													 ALLOCSET_DEFAULT_INITSIZE,
													 ALLOCSET_DEFAULT_MAXSIZE);
	MemoryContext another_mcxt = AllocSetContextCreate(ErrorContext,
													 "Another memory context",
													 ALLOCSET_DEFAULT_MINSIZE,
													 ALLOCSET_DEFAULT_INITSIZE,
													 ALLOCSET_DEFAULT_MAXSIZE);
	MemoryContextSwitchTo(mcxt);
	char *pointer = palloc(500);
	pointer += 200;

	(((StandardChunkHeader *) pointer) - 1)->sharedHeader = another_mcxt;

	// check for a rare case of a false negative when memory just before 
	// pointer happens to contain the address of the mcxt it's looking for
	bool contains = MemoryContextContainsGenericAllocation(mcxt, pointer);
	assert_true(contains);
}

static void
test__MemoryContextContainsGenericAllocation_MultipleAllocations(void **state) {
	MemoryContext mcxt = AllocSetContextCreate(ErrorContext,
													 "A memory context",
													 ALLOCSET_DEFAULT_MINSIZE,
													 ALLOCSET_DEFAULT_INITSIZE,
													 ALLOCSET_DEFAULT_MAXSIZE);

	MemoryContextSwitchTo(mcxt);

	for (Size s = 1; s < 5 * ALLOCSET_DEFAULT_INITSIZE; s *= 16) {
		assert_true(MemoryContextContainsGenericAllocation(mcxt, palloc(s)));
	}
}

static void
test__MemoryContextContainsGenericAllocation_DoesNotContainNullPointer(void **state)
{
	MemoryContext mcxt = AllocSetContextCreate(ErrorContext,
													 "TestContext",
													 ALLOCSET_DEFAULT_MINSIZE,
													 ALLOCSET_DEFAULT_INITSIZE,
													 ALLOCSET_DEFAULT_MAXSIZE);
	bool contains = MemoryContextContainsGenericAllocation(mcxt, NULL);
	assert_false(contains);
}

/*
 * A chunk that was freed through the allocator carries the freed marker;
 * reusing it through pfree, repalloc or repalloc_huge must panic instead
 * of corrupting the freelist
 */
static void
test__FreedChunk__PanicsOnReuse(void **state)
{
	CreateTestContext();

	void *pointer = palloc(500);

	pfree(pointer);

	/* every entry point must refuse the freed chunk */
	ASSERT_PANICS(pfree(pointer));
	ASSERT_PANICS(pointer = repalloc(pointer, 500));
	ASSERT_PANICS(pointer = repalloc_huge(pointer, 500));
}

/*
 * pfree() must not follow a corrupted owning context to the free_p()
 * dispatch: a null context, or a context whose NodeTag is not a memory
 * context type, must panic instead of the wild dispatch
 */
static void
test__pfree__PanicsOnCorruptOwningContext(void **state)
{
	/* Memory whose first word is not a memory context NodeTag */
	static int bogusTag = T_Invalid;
	MemoryContext corruptContexts[2];
	int			i;

	corruptContexts[0] = NULL;
	corruptContexts[1] = (MemoryContext) &bogusTag;

	for (i = 0; i < lengthof(corruptContexts); i++)
	{
		CreateTestContext();

		void *pointer = palloc(500);
		StandardChunkHeader *header = (StandardChunkHeader *)
			((char *) pointer - STANDARDCHUNKHEADERSIZE);
		MemoryContext savedContext = header->sharedHeader->context;

		header->sharedHeader->context = corruptContexts[i];

		ASSERT_PANICS(pfree(pointer));

		/* Restore the context so that the shared header stays consistent */
		header->sharedHeader->context = savedContext;

		pfree(pointer);
	}
}

int
main(int argc, char* argv[])
{
	cmockery_parse_arguments(argc, argv);

	const UnitTest tests[] = {
		unit_test(test__MemoryContextContainsGenericAllocation_DoesContain),
		unit_test(test__MemoryContextContainsGenericAllocation_DoesNotContainAllocationFromAnotherMemoryContext),
		unit_test(test__MemoryContextContainsGenericAllocation_MultipleAllocations),
		unit_test(test__MemoryContextContainsGenericAllocation_FalsePositive),
		unit_test(test__MemoryContextContainsGenericAllocation_FalseNegative),
		unit_test(test__MemoryContextContainsGenericAllocation_DoesNotContainNullPointer),
		unit_test(test__FreedChunk__PanicsOnReuse),
		unit_test(test__pfree__PanicsOnCorruptOwningContext)
	};

	return run_tests(tests);
}

