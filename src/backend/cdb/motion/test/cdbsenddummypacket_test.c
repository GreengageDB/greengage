#include <unistd.h>
#include <stdarg.h>
#include <stddef.h>
#include <setjmp.h>
#include "cmockery.h"

#include "../../motion/ic_udpifc.c"
/* for readPacket(); its object is excluded from the link (EXCL_OBJS) */
#include "../../motion/ic_tcp.c"
#include "../../motion/ic_proxy_iobuf.h"
#include "../../motion/ic_proxy_pkt_cache.h"
#include "../../motion/ic_proxy_packet.h"
#include "utils/resgroup.h"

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
 * Guard tests for the receive-path length checks: RecvTupleChunk's
 * tcSize-vs-msgSize check (all transports) and readPacket's
 * msgSize-vs-Gp_max_packet_size check.
 */

static MemoryContext exception_cxt;

static ChunkTransportState test_ts;
static SliceTable test_slice_table;

#define EXPECT_ERROR_START \
	MemoryContextSwitchTo(exception_cxt); \
	reported_elevel = 0; \
	reported_sqlerrcode = 0; \
	reported_errmsg[0] = '\0'; \
	PG_TRY(); \
	{

#define EXPECT_ERROR_END \
	} \
	PG_CATCH(); \
	{ \
		MemoryContextSwitchTo(exception_cxt); \
		FlushErrorState(); \
	} \
	PG_END_TRY();

/* one message whose only chunk claims more bytes than the message holds */
static void
test_recv_tuple_chunk_oversized_tcsize(void **state)
{
	MotionConn	conn;
	uint8		buf[128];
	uint16		chunk_size = 100;

	memset(&conn, 0, sizeof(conn));
	memset(buf, 0, sizeof(buf));
	memcpy(buf + sizeof(icpkthdr), &chunk_size, sizeof(uint16));

	Gp_interconnect_type = INTERCONNECT_TYPE_UDPIFC;
	Gp_max_packet_size = 16384;

	conn.pBuff = buf;
	conn.msgPos = buf;
	conn.msgSize = sizeof(icpkthdr) + 8;

	EXPECT_ERROR_START
	(void) RecvTupleChunk(&conn, &test_ts);
	EXPECT_ERROR_END

	assert_int_equal(reported_elevel, ERROR);
	assert_int_equal(reported_sqlerrcode, ERRCODE_GP_INTERCONNECTION_ERROR);
	assert_string_equal(reported_errmsg, "interconnect error parsing message");
}

/* the same message with an in-range chunk size passes the guard */
static void
test_recv_tuple_chunk_valid_tcsize(void **state)
{
	MotionConn	conn;
	uint8		buf[128];
	uint16		chunk_size = 0;		/* header only, no payload */
	TupleChunkListItem item = NULL;

	memset(&conn, 0, sizeof(conn));
	memset(buf, 0, sizeof(buf));
	memcpy(buf + sizeof(icpkthdr), &chunk_size, sizeof(uint16));

	Gp_interconnect_type = INTERCONNECT_TYPE_UDPIFC;
	Gp_max_packet_size = 16384;

	conn.pBuff = buf;
	conn.msgPos = buf;
	conn.msgSize = sizeof(icpkthdr) + TUPLE_CHUNK_HEADER_SIZE;

	EXPECT_ERROR_START
	item = RecvTupleChunk(&conn, &test_ts);
	EXPECT_ERROR_END

	assert_int_equal(reported_elevel, 0);
	assert_true(item != NULL);
}

/* feed readPacket a header claiming more than Gp_max_packet_size */
static void
test_read_packet_oversized_msgsize(void **state)
{
	MotionConn	conn;
	int			fds[2];
	uint8		header[PACKET_HEADER_SIZE];
	uint32		claimed = 0x7FFFFFFF;

	memcpy(header, &claimed, sizeof(uint32));

	memset(&conn, 0, sizeof(conn));
	Gp_interconnect_type = INTERCONNECT_TYPE_TCP;
	Gp_max_packet_size = 16384;

	if (socketpair(AF_UNIX, SOCK_STREAM, 0, fds) != 0)
		fail();
	(void) write(fds[1], header, sizeof(header));
	shutdown(fds[1], SHUT_WR);
	close(fds[1]);

	conn.sockfd = fds[0];
	conn.pBuff = palloc(Gp_max_packet_size);
	conn.msgPos = conn.pBuff;
	conn.recvBytes = 0;

	EXPECT_ERROR_START
	readPacket(&conn, &test_ts);
	EXPECT_ERROR_END

	close(fds[0]);

	assert_int_equal(reported_elevel, ERROR);
	assert_int_equal(reported_sqlerrcode, ERRCODE_GP_INTERCONNECTION_ERROR);
	assert_string_equal(reported_errmsg, "interconnect error parsing message");
}

/* an in-range msgSize passes the guard and the packet is consumed */
static void
test_read_packet_valid_msgsize(void **state)
{
	MotionConn	conn;
	int			fds[2];
	uint8		packet[8];
	uint32		claimed = sizeof(packet);

	memcpy(packet, &claimed, sizeof(uint32));

	memset(&conn, 0, sizeof(conn));
	Gp_interconnect_type = INTERCONNECT_TYPE_TCP;
	Gp_max_packet_size = 16384;

	if (socketpair(AF_UNIX, SOCK_STREAM, 0, fds) != 0)
		fail();
	(void) write(fds[1], packet, sizeof(packet));
	shutdown(fds[1], SHUT_WR);
	close(fds[1]);

	conn.sockfd = fds[0];
	conn.pBuff = palloc(Gp_max_packet_size);
	conn.msgPos = conn.pBuff;
	conn.recvBytes = 0;

	EXPECT_ERROR_START
	readPacket(&conn, &test_ts);
	EXPECT_ERROR_END

	close(fds[0]);

	assert_int_equal(reported_elevel, 0);
	assert_int_equal(conn.recvBytes, sizeof(packet));
}

static void
test_ibuf_noop_callback(void *opaque, const void *data, uint16 size)
{
	(void) opaque;
	(void) data;
	(void) size;
}

static uint16
test_ibuf_get_packet_size(const void *data)
{
	uint16		sz;

	memcpy(&sz, data, sizeof(uint16));
	return sz;
}

static ICProxyIBuf test_ibuf;
static bool test_ibuf_cache_ready = false;

static void
test_ibuf_reset(void)
{
	Gp_max_packet_size = 16384;
	if (!test_ibuf_cache_ready)
	{
		ic_proxy_pkt_cache_init(IC_PROXY_MAX_PKT_SIZE);
		test_ibuf_cache_ready = true;
	}
	memset(&test_ibuf, 0, sizeof(test_ibuf));
	ic_proxy_ibuf_init(&test_ibuf, sizeof(uint16), test_ibuf_get_packet_size);
}

static void
test_ibuf_push(uint8 *data, uint16 size)
{
	ic_proxy_ibuf_push(&test_ibuf, (const char *) data, size,
					   test_ibuf_noop_callback, NULL);
}

/* wire-claimed packet size is rejected when it exceeds the cache buffer */
static void
test_ic_proxy_ibuf_oversized_packet(void **state)
{
	uint8		data[16];
	uint16		claimed = 0xFFFF;

	memset(data, 0, sizeof(data));
	memcpy(data, &claimed, sizeof(uint16));

	/* first push buffers the incomplete packet, second push re-evaluates it */
	test_ibuf_reset();
	EXPECT_ERROR_START
	test_ibuf_push(data, 12);
	test_ibuf_push(data, 4);
	EXPECT_ERROR_END

	assert_int_equal(reported_elevel, ERROR);
	assert_int_equal(reported_sqlerrcode, ERRCODE_GP_INTERCONNECTION_ERROR);
}

/* an in-range packet completes normally */
static void
test_ic_proxy_ibuf_valid_packet(void **state)
{
	uint8		data[16];
	uint16		claimed = 12;

	memset(data, 0, sizeof(data));
	memcpy(data, &claimed, sizeof(uint16));

	test_ibuf_reset();
	EXPECT_ERROR_START
	test_ibuf_push(data, 12);
	EXPECT_ERROR_END

	assert_int_equal(reported_elevel, 0);
}

/* cpuset_len exceeding the remaining buffer is rejected */
static void
test_deserialize_resgroup_short_cpuset(void **state)
{
	ResGroupCaps caps;
	Oid			groupId = 0;
	char		buf[128];
	int			len = 6 * (int) sizeof(int32) + (int) sizeof(int32);
	unsigned int cpuset_len = 64;
	unsigned int n = htonl(cpuset_len);

	memset(buf, 0, sizeof(buf));
	memcpy(buf + 6 * sizeof(int32), &n, sizeof(n));

	EXPECT_ERROR_START
	DeserializeResGroupInfo(&caps, &groupId, buf, len);
	EXPECT_ERROR_END

	assert_int_equal(reported_elevel, ERROR);
	assert_int_equal(reported_sqlerrcode, ERRCODE_PROTOCOL_VIOLATION);
}

/* a well-formed buffer deserializes without error */
static void
test_deserialize_resgroup_valid(void **state)
{
	ResGroupCaps caps;
	Oid			groupId = 0;
	char		buf[128];
	int			len = 6 * (int) sizeof(int32) + (int) sizeof(int32) + 4 +
	(int) sizeof(int32);
	unsigned int cpuset_len = 4;
	unsigned int n = htonl(cpuset_len);

	memset(buf, 0, sizeof(buf));
	memcpy(buf + 6 * sizeof(int32), &n, sizeof(n));

	EXPECT_ERROR_START
	DeserializeResGroupInfo(&caps, &groupId, buf, len);
	EXPECT_ERROR_END

	assert_int_equal(reported_elevel, 0);
}

/* a buffer ending exactly after the cpuset lacks the trailing group id */
static void
test_deserialize_resgroup_missing_trailing(void **state)
{
	ResGroupCaps caps;
	Oid			groupId = 0;
	char		buf[128];
	int			len = 7 * (int) sizeof(int32) + 4;
	unsigned int cpuset_len = 4;
	unsigned int n = htonl(cpuset_len);

	memset(buf, 0, sizeof(buf));
	memcpy(buf + 6 * sizeof(int32), &n, sizeof(n));

	EXPECT_ERROR_START
	DeserializeResGroupInfo(&caps, &groupId, buf, len);
	EXPECT_ERROR_END

	assert_int_equal(reported_elevel, ERROR);
	assert_int_equal(reported_sqlerrcode, ERRCODE_PROTOCOL_VIOLATION);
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

	memset(&test_ts, 0, sizeof(test_ts));
	test_ts.sliceTable = &test_slice_table;

	{
		const UnitTest guard_tests[] = {
			unit_test(test_recv_tuple_chunk_oversized_tcsize),
			unit_test(test_recv_tuple_chunk_valid_tcsize),
			unit_test(test_read_packet_oversized_msgsize),
			unit_test(test_read_packet_valid_msgsize),
			unit_test(test_ic_proxy_ibuf_oversized_packet),
			unit_test(test_ic_proxy_ibuf_valid_packet),
			unit_test(test_deserialize_resgroup_short_cpuset),
			unit_test(test_deserialize_resgroup_valid),
			unit_test(test_deserialize_resgroup_missing_trailing),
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
