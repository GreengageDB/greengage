#include <unistd.h>
#include <stdarg.h>
#include <stddef.h>
#include <setjmp.h>
#include "cmockery.h"

#include "../../motion/ic_udpifc.c"

bool break_loop = false;

/*
 * PROTOTYPES
 */

extern ssize_t __real_sendto(int sockfd, const void *buf, size_t len, int flags,
							 const struct sockaddr *dest_addr, socklen_t addrlen);
int __wrap_errcode(int sqlerrcode);
int __wrap_errdetail(const char *fmt,...);
int __wrap_errmsg(const char *fmt,...);
ssize_t __wrap_sendto(int sockfd, const void *buf, size_t len, int flags,
					  const struct sockaddr *dest_addr, socklen_t addrlen);
void __wrap_elog_finish(int elevel, const char *fmt,...);
void __wrap_elog_start(const char *filename, int lineno, const char *funcname);
void __wrap_errfinish(int dummy __attribute__((unused)),...);
void __wrap_write_log(const char *fmt,...);
bool __wrap_errstart(int elevel, const char *domain);

/*
 * WRAPPERS
 */

/* Error capture for the guard tests: record ereport(ERROR) fields and
 * turn the ERROR into a PG_RE_THROW() the tests catch with PG_TRY.
 * LOG and below stays silent. */
static int	reported_elevel = 0;
static int	reported_sqlerrcode = 0;
static char reported_errmsg[256];

int __wrap_errcode(int sqlerrcode)  { reported_sqlerrcode = sqlerrcode; return 0;}
int __wrap_errdetail(const char *fmt,...) { return 0; }
int __wrap_errmsg(const char *fmt,...)
{
	snprintf(reported_errmsg, sizeof(reported_errmsg), "%s", fmt);
	return 0;
}
void __wrap_elog_start(const char *filename, int lineno, const char *funcname) {}
void __wrap_errfinish(int dummy __attribute__((unused)),...)
{
	if (reported_elevel >= ERROR)
		PG_RE_THROW();
}
bool __wrap_errstart(int elevel, const char *domain)
{
	if (elevel >= ERROR)
	{
		reported_elevel = elevel;
		return true;
	}
	return false;
}

void
__wrap_write_log(const char *fmt,...)
{
	/* check if we actually receive the message that sends the error */
	if (strcmp("Interconnect error: short conn receive (\%d)", fmt) == 0)
		break_loop = true;
}

void
__wrap_elog_finish(int elevel, const char *fmt,...)
{
	assert_true(elevel <= LOG);
}

ssize_t
__wrap_sendto(int sockfd, const void *buf, size_t len, int flags, const struct sockaddr *dest_addr, socklen_t addrlen)
{
	assert_true(sockfd != PGINVALID_SOCKET);
#if defined(__darwin__)
	if (udp_dummy_packet_sockaddr.ss_family == AF_INET6)
	{
		const struct sockaddr_in6 *in6 = (const struct sockaddr_in6 *) dest_addr;
		char address[INET6_ADDRSTRLEN];
		inet_ntop(AF_INET6, &in6->sin6_addr, address, sizeof(address));
		/* '::' and '::1' should always be '::1' */
		assert_true(strcmp("::1", address) == 0);
	}
#endif

	return	__real_sendto(sockfd, buf, len, flags, dest_addr, addrlen);
}

/*
 * HELPER FUNCTIONS
 */

static void wait_for_receiver(bool should_fail)
{
	int counter = 0;
	/* break_loop should be reset at the beginning of each test
	 * The while loop will end early once __wrap_write_log is called;
	 * this should happen when the receiver polls the message that
	 * SendDummyPacket sends.
	 */
	while(!break_loop)
	{
		/* we are sleeping for a generous amount of time; we should never
		 * need this much time. There is something wrong if it takes this long.
		 *
		 * expect to fail if the communication is invalid, i.e,. IPv4 to IPv6
		 */
		if (counter > 2)
			break;
		sleep(1);
		counter++;
	}

	if (should_fail)
		assert_true(counter > 2);
	else
		assert_true(counter < 2);
}

static void
start_receiver()
{
	pthread_attr_t	t_atts;
	sigset_t		pthread_sigs;
	int				pthread_err;

	pthread_attr_init(&t_atts);
	pthread_attr_setstacksize(&t_atts, Max(PTHREAD_STACK_MIN, (128 * 1024)));
	ic_set_pthread_sigmasks(&pthread_sigs);
	pthread_err = pthread_create(&ic_control_info.threadHandle, &t_atts, rxThreadFunc, NULL);
	ic_reset_pthread_sigmasks(&pthread_sigs);

	pthread_attr_destroy(&t_atts);
	if (pthread_err != 0)
	{
		ic_control_info.threadCreated = false;
		printf("failed to create thread");
		fail();
	}

	ic_control_info.threadCreated = true;
}

static sa_family_t
create_sender_socket(sa_family_t af)
{
	int sockfd = socket(af,
						SOCK_DGRAM,
						0);
	if (sockfd < 0)
	{
		printf("send dummy packet failed, create socket failed: %m\n");
		fail();
		return PGINVALID_SOCKET;
	}

	if (!pg_set_noblock(sockfd))
	{
		if (sockfd >= 0)
		{
			closesocket(sockfd);
		}
		printf("send dummy packet failed, setting socket with noblock failed: %m\n");
		fail();
		return PGINVALID_SOCKET;
	}

	return sockfd;
}

/*
 * START UNIT TEST
 */

static void
test_send_dummy_packet_ipv4_to_ipv4(void **state)
{
	break_loop = false;
	int listenerSocketFd;
	uint16 listenerPort;
	int txFamily;

	interconnect_address = "0.0.0.0";
	Gp_interconnect_address_type = INTERCONNECT_ADDRESS_TYPE_UNICAST;
	setupUDPListeningSocket(&listenerSocketFd, &listenerPort, &txFamily, &udp_dummy_packet_sockaddr);

	Gp_listener_port = (listenerPort << 16);
	UDP_listenerFd = listenerSocketFd;

	ICSenderSocket = create_sender_socket(AF_INET);
	ICSenderFamily = AF_INET;

	SendDummyPacket();

	const struct sockaddr_in *in = (const struct sockaddr_in *) &udp_dummy_packet_sockaddr;
	assert_true(txFamily == AF_INET);
	assert_true(in->sin_family == AF_INET);
	assert_true(listenerPort == ntohs(in->sin_port));
	assert_true(strcmp("0.0.0.0", inet_ntoa(in->sin_addr)) == 0);

	wait_for_receiver(false);
}

/* Sending from IPv4 to receiving on IPv6 is currently not supported.
 * The size of AF_INET6 is bigger than the side of IPv4, so converting from
 * IPv6 to IPv4 may potentially not work.
 */
static void
test_send_dummy_packet_ipv4_to_ipv6_should_fail(void **state)
{
	break_loop = false;
	int listenerSocketFd;
	uint16 listenerPort;
	int txFamily;

	interconnect_address = "::";
	Gp_interconnect_address_type = INTERCONNECT_ADDRESS_TYPE_UNICAST;
	setupUDPListeningSocket(&listenerSocketFd, &listenerPort, &txFamily, &udp_dummy_packet_sockaddr);

	Gp_listener_port = (listenerPort << 16);
	UDP_listenerFd = listenerSocketFd;

	ICSenderSocket = create_sender_socket(AF_INET);
	ICSenderFamily = AF_INET;

	SendDummyPacket();

	const struct sockaddr_in6 *in6 = (const struct sockaddr_in6 *) &udp_dummy_packet_sockaddr;
	assert_true(txFamily == AF_INET6);
	assert_true(in6->sin6_family == AF_INET6);
	assert_true(listenerPort == ntohs(in6->sin6_port));

	wait_for_receiver(true);
}

static void
test_send_dummy_packet_ipv6_to_ipv6(void **state)
{
	break_loop = false;
	int listenerSocketFd;
	uint16 listenerPort;
	int txFamily;

	interconnect_address = "::1";
	Gp_interconnect_address_type = INTERCONNECT_ADDRESS_TYPE_UNICAST;
	setupUDPListeningSocket(&listenerSocketFd, &listenerPort, &txFamily, &udp_dummy_packet_sockaddr);

	Gp_listener_port = (listenerPort << 16);
	UDP_listenerFd = listenerSocketFd;

	ICSenderSocket = create_sender_socket(AF_INET6);
	ICSenderFamily = AF_INET6;

	SendDummyPacket();

	const struct sockaddr_in6 *in6 = (const struct sockaddr_in6 *) &udp_dummy_packet_sockaddr;
	assert_true(txFamily == AF_INET6);
	assert_true(in6->sin6_family == AF_INET6);
	assert_true(listenerPort == ntohs(in6->sin6_port));

	wait_for_receiver(false);
}

static void
test_send_dummy_packet_ipv6_to_ipv4(void **state)
{
	break_loop = false;
	int listenerSocketFd;
	uint16 listenerPort;
	int txFamily;

	interconnect_address = "0.0.0.0";
	Gp_interconnect_address_type = INTERCONNECT_ADDRESS_TYPE_UNICAST;
	setupUDPListeningSocket(&listenerSocketFd, &listenerPort, &txFamily, &udp_dummy_packet_sockaddr);

	Gp_listener_port = (listenerPort << 16);
	UDP_listenerFd = listenerSocketFd;

	ICSenderSocket = create_sender_socket(AF_INET6);
	ICSenderFamily = AF_INET6;

	SendDummyPacket();

	const struct sockaddr_in *in = (const struct sockaddr_in *) &udp_dummy_packet_sockaddr;
	assert_true(txFamily == AF_INET);
	assert_true(in->sin_family == AF_INET);
	assert_true(listenerPort == ntohs(in->sin_port));
	assert_true(strcmp("0.0.0.0", inet_ntoa(in->sin_addr)) == 0);

	wait_for_receiver(false);
}


/*
 * These tests check possibility to send dummy packets in the wildcard mode
 * Actual Linux distributions return addresses for both families on dual-stack
 * machines when the exact family isn't requested, but the IPv6 address follows
 * the IPv4 one. GPDB 7 uses first availble address in the current
 * implementaton in opposite to GPDB 6 that reorders list in favor of IPv6
 */
static void
test_send_dummy_packet_ipv4_to_wildcard(void **state)
{
	break_loop = false;
	int listenerSocketFd;
	uint16 listenerPort;
	int txFamily;

	interconnect_address = NULL;
	Gp_interconnect_address_type = INTERCONNECT_ADDRESS_TYPE_WILDCARD;
	setupUDPListeningSocket(&listenerSocketFd, &listenerPort, &txFamily, &udp_dummy_packet_sockaddr);

	Gp_listener_port = (listenerPort << 16);
	UDP_listenerFd = listenerSocketFd;

	ICSenderSocket = create_sender_socket(AF_INET);
	ICSenderFamily = AF_INET;

	SendDummyPacket();

	const struct sockaddr_in *in = (const struct sockaddr_in *) &udp_dummy_packet_sockaddr;
	assert_true(txFamily == AF_INET);
	assert_true(in->sin_family == AF_INET);
	assert_true(listenerPort == ntohs(in->sin_port));
	assert_true(strcmp("0.0.0.0", inet_ntoa(in->sin_addr)) == 0);

	wait_for_receiver(false);
}


static void
test_send_dummy_packet_ipv6_to_wildcard(void **state)
{
	break_loop = false;
	int listenerSocketFd;
	uint16 listenerPort;
	int txFamily;

	interconnect_address = NULL;
	Gp_interconnect_address_type = INTERCONNECT_ADDRESS_TYPE_WILDCARD;
	setupUDPListeningSocket(&listenerSocketFd, &listenerPort, &txFamily, &udp_dummy_packet_sockaddr);

	Gp_listener_port = (listenerPort << 16);
	UDP_listenerFd = listenerSocketFd;

	ICSenderSocket = create_sender_socket(AF_INET6);
	ICSenderFamily = AF_INET6;

	SendDummyPacket();

	const struct sockaddr_in *in = (const struct sockaddr_in *) &udp_dummy_packet_sockaddr;
	assert_true(txFamily == AF_INET);
	assert_true(in->sin_family == AF_INET);
	assert_true(listenerPort == ntohs(in->sin_port));
	assert_true(strcmp("0.0.0.0", inet_ntoa(in->sin_addr)) == 0);

	wait_for_receiver(false);
}


/*
 * Guard tests for CvtChunksToTup(): the malformed-packet length checks
 * fire before any descriptor use, so crafted chunks and a zeroed
 * SerTupInfo are enough.
 */

static MemoryContext exception_cxt;

/* Build one chunk list item with the given chunk_length and header type. */
static TupleChunkListItem
make_chunk(uint32 chunk_length, uint16 tc_type)
{
	TupleChunkListItem item = palloc0(sizeof(TupleChunkListItemData) + 64);
	uint16		v = tc_type;

	memset(item->chunk_data, 0, sizeof(uint16));
	memcpy(item->chunk_data + 2, &v, sizeof(uint16));
	item->chunk_length = chunk_length;
	return item;
}

/* make_chunk, plus bodylen payload bytes after the chunk header. */
static TupleChunkListItem
make_chunk_body(uint32 chunk_length, uint16 tc_type, const void *body,
				int bodylen)
{
	TupleChunkListItem item = make_chunk(chunk_length, tc_type);

	memcpy(item->chunk_data + TUPLE_CHUNK_HEADER_SIZE, body, bodylen);
	return item;
}

/* Assert CvtChunksToTup raises ERROR with the expected code and message. */
static void
expect_cvt_error(TupleChunkList tcList, int expected_code,
				 const char *expected_msg)
{
	MemoryContext oldcxt = MemoryContextSwitchTo(exception_cxt);
	SerTupInfo	serInfo;

	memset(&serInfo, 0, sizeof(serInfo));
	reported_elevel = 0;
	reported_sqlerrcode = 0;
	reported_errmsg[0] = '\0';

	PG_TRY();
	{
		(void) CvtChunksToTup(tcList, &serInfo, NULL);
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(exception_cxt);
		FlushErrorState();
	}
	PG_END_TRY();

	MemoryContextSwitchTo(oldcxt);

	assert_int_equal(reported_elevel, ERROR);
	assert_int_equal(reported_sqlerrcode, expected_code);
	assert_string_equal(reported_errmsg, expected_msg);
}

/* TC_WHOLE chunk shorter than its own header: negative payload length. */
static void
test_cvt_chunks_whole_chunk_length_below_header(void **state)
{
	TupleChunkListData tcList;

	memset(&tcList, 0, sizeof(tcList));
	tcList.p_first = make_chunk(TUPLE_CHUNK_HEADER_SIZE - 1, TC_WHOLE);
	tcList.num_chunks = 1;

	expect_cvt_error(&tcList, ERRCODE_PROTOCOL_VIOLATION,
					 "serialized tuple data is too short: %d bytes");
}

/* Same, for Assert traps: FATAL via ExceptionalCondition, no errcode. */
static void
expect_cvt_trap(TupleChunkList tcList)
{
	MemoryContext oldcxt = MemoryContextSwitchTo(exception_cxt);
	SerTupInfo	serInfo;

	memset(&serInfo, 0, sizeof(serInfo));
	reported_elevel = 0;
	reported_sqlerrcode = 0;

	PG_TRY();
	{
		(void) CvtChunksToTup(tcList, &serInfo, NULL);
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(exception_cxt);
		FlushErrorState();
	}
	PG_END_TRY();

	MemoryContextSwitchTo(oldcxt);

	assert_int_equal(reported_elevel, FATAL);
}

/* TC_PARTIAL_START whose first chunk is shorter than the header: the
 * assert on the RecvTupleChunk chunk_length invariant traps. */
static void
test_cvt_chunks_partial_start_length_below_header(void **state)
{
	TupleChunkListData tcList;

	memset(&tcList, 0, sizeof(tcList));
	tcList.p_first = make_chunk(TUPLE_CHUNK_HEADER_SIZE - 1, TC_PARTIAL_START);
	tcList.num_chunks = 1;

	expect_cvt_trap(&tcList);
}

/* A well-formed first chunk, then a TC_PARTIAL_END below the header size. */
static void
test_cvt_chunks_partial_end_length_below_header(void **state)
{
	TupleChunkListData tcList;
	TupleChunkListItem first = make_chunk(TUPLE_CHUNK_HEADER_SIZE + 2, TC_PARTIAL_START);
	TupleChunkListItem second = make_chunk(TUPLE_CHUNK_HEADER_SIZE - 2, TC_PARTIAL_END);

	first->p_next = second;
	memset(&tcList, 0, sizeof(tcList));
	tcList.p_first = first;
	tcList.num_chunks = 2;

	expect_cvt_trap(&tcList);
}

/* Valid lengths, wrong chunk types: the length guards must not fire. */
static void
test_cvt_chunks_valid_lengths_reach_type_check(void **state)
{
	TupleChunkListData tcList;
	TupleChunkListItem first = make_chunk(TUPLE_CHUNK_HEADER_SIZE + 2, TC_PARTIAL_START);
	TupleChunkListItem second = make_chunk(TUPLE_CHUNK_HEADER_SIZE + 2, TC_WHOLE);

	first->p_next = second;
	memset(&tcList, 0, sizeof(tcList));
	tcList.p_first = first;
	tcList.num_chunks = 2;

	expect_cvt_error(&tcList, ERRCODE_PROTOCOL_VIOLATION,
					 "last chunk of collection must have type TC_PARTIAL_END");
}

/*
 * Tuple-body length guards: these fire while reading serData, before any
 * tuple materialization, so no TupleDesc is needed.  A TC_WHOLE chunk
 * whose payload is just a length field (or two) reaches them directly.
 */

/* Negative tupbodylen (not the record-cache magic). */
static void
test_cvt_chunks_negative_tupbodylen(void **state)
{
	TupleChunkListData tcList;
	int32		body = -5;

	memset(&tcList, 0, sizeof(tcList));
	tcList.p_first = make_chunk_body(TUPLE_CHUNK_HEADER_SIZE + (uint32) sizeof(int32),
									 TC_WHOLE, &body, sizeof(body));
	tcList.num_chunks = 1;

	expect_cvt_error(&tcList, ERRCODE_PROTOCOL_VIOLATION,
					 "invalid tuple body length %d (received %d bytes)");
}

/* tupbodylen larger than the received payload. */
static void
test_cvt_chunks_oversized_tupbodylen(void **state)
{
	TupleChunkListData tcList;
	int32		body = 1000;

	memset(&tcList, 0, sizeof(tcList));
	tcList.p_first = make_chunk_body(TUPLE_CHUNK_HEADER_SIZE + (uint32) sizeof(int32),
									 TC_WHOLE, &body, sizeof(body));
	tcList.num_chunks = 1;

	expect_cvt_error(&tcList, ERRCODE_PROTOCOL_VIOLATION,
					 "invalid tuple body length %d (received %d bytes)");
}

/* Record-cache magic with no room for the cache size field. */
static void
test_cvt_chunks_record_cache_too_short(void **state)
{
	TupleChunkListData tcList;
	int32		body = -1;	/* RECORD_CACHE_MAGIC_TUPLEN */

	memset(&tcList, 0, sizeof(tcList));
	tcList.p_first = make_chunk_body(TUPLE_CHUNK_HEADER_SIZE + (uint32) sizeof(int32),
									 TC_WHOLE, &body, sizeof(body));
	tcList.num_chunks = 1;

	expect_cvt_error(&tcList, ERRCODE_PROTOCOL_VIOLATION,
					 "serialized record type cache is too short: %d bytes");
}

/* Record-cache size exceeding the remaining payload. */
static void
test_cvt_chunks_record_cache_oversized(void **state)
{
	TupleChunkListData tcList;
	int32		body[2] = {-1, 1000};	/* magic, then bogus cache size */

	memset(&tcList, 0, sizeof(tcList));
	tcList.p_first = make_chunk_body(TUPLE_CHUNK_HEADER_SIZE + (uint32) sizeof(body),
									 TC_WHOLE, body, sizeof(body));
	tcList.num_chunks = 1;

	expect_cvt_error(&tcList, ERRCODE_PROTOCOL_VIOLATION,
					 "record type cache size %d exceeds received data (%d bytes)");
}

/*
 * Test if IPv6 is supported.
 *
 * Sometimes even if IPv6 socket is successfully created it is not possible
 * to bind an address to it (if IPv6 is disabled).
 * 
 * Note: this is not a general solution and should only be used for this
 * specific test. It is theoretically possible that loopback IPv6 address
 * is available but real IPv6 addresses aren't. However, checking for that
 * would be a lot more complicated
 */
static bool is_ipv6_supported(void) {
	int sockfd = socket(AF_INET6, SOCK_DGRAM, 0);
	if (sockfd < 0 && errno == EAFNOSUPPORT)
		return false;

	const struct sockaddr_in6 socket_struct = {.sin6_family = AF_INET6, .sin6_addr = in6addr_loopback};
	int res = bind(sockfd, (const struct sockaddr *) &socket_struct, sizeof(socket_struct));
	if (res < 0 && errno == EADDRNOTAVAIL)
		return false;

	closesocket(sockfd);
	return true;
}

int
main(int argc, char* argv[])
{
	cmockery_parse_arguments(argc, argv);

	log_min_messages = DEBUG1;

	MemoryContextInit();
	exception_cxt = AllocSetContextCreate(TopMemoryContext,
										  "mock error handling context",
										  ALLOCSET_DEFAULT_MINSIZE,
										  ALLOCSET_DEFAULT_INITSIZE,
										  ALLOCSET_DEFAULT_MAXSIZE);

	{
		const UnitTest guard_tests[] = {
			unit_test(test_cvt_chunks_whole_chunk_length_below_header),
			unit_test(test_cvt_chunks_partial_start_length_below_header),
			unit_test(test_cvt_chunks_partial_end_length_below_header),
			unit_test(test_cvt_chunks_valid_lengths_reach_type_check),
			unit_test(test_cvt_chunks_negative_tupbodylen),
			unit_test(test_cvt_chunks_oversized_tupbodylen),
			unit_test(test_cvt_chunks_record_cache_too_short),
			unit_test(test_cvt_chunks_record_cache_oversized),
		};

		if (run_tests(guard_tests) != 0)
			return 1;
	}

	start_receiver();

	if (is_ipv6_supported())
	{
		const UnitTest tests[] = {
			unit_test(test_send_dummy_packet_ipv4_to_ipv4),
			unit_test(test_send_dummy_packet_ipv4_to_ipv6_should_fail),
			unit_test(test_send_dummy_packet_ipv6_to_ipv6),
			unit_test(test_send_dummy_packet_ipv6_to_ipv4),
			unit_test(test_send_dummy_packet_ipv4_to_wildcard),
			unit_test(test_send_dummy_packet_ipv6_to_wildcard),
		};
		return run_tests(tests);
	}
	else
	{
		printf("WARNING: IPv6 is not supported, skipping unittest\n");
		const UnitTest tests[] = {
			unit_test(test_send_dummy_packet_ipv4_to_ipv4),
			unit_test(test_send_dummy_packet_ipv4_to_wildcard),
		};
		return run_tests(tests);
	}
	return 0;
}
