#include <stdarg.h>
#include <stddef.h>
#include <setjmp.h>
#include <pthread.h>
#include <unistd.h>
#include "cmockery.h"
#include "postgres.h"
#include "miscadmin.h"
#include "utils/memutils.h"

#include "../latch.c"

#define LATCH_TEST_TIMEOUT_MS	100
#define LATCH_TEST_ITERATIONS	20000
#define LATCH_TEST_DELAY_RANGE	1000

static Latch test_latch;
static WaitEventSet *test_wait_set;
static volatile int test_go;
static volatile int test_done;
static volatile int test_stop;
static volatile int test_delay;

static void *
setter_thread(void *arg)
{
	for (;;)
	{
		if (__atomic_load_n(&test_stop, __ATOMIC_ACQUIRE))
			break;

		if (!__atomic_load_n(&test_go, __ATOMIC_ACQUIRE))
		{
			pg_spin_delay();
			continue;
		}

		__atomic_store_n(&test_go, 0, __ATOMIC_RELEASE);
		for (int i = 0; i < test_delay; i++)
			pg_spin_delay();
		SetLatch(&test_latch);
		__atomic_store_n(&test_done, 1, __ATOMIC_RELEASE);
	}

	return NULL;
}

static void
test__latch_set_wakes_waiter(void **state)
{
	pthread_t	setter;
	WaitEvent	event;
	int			iter;

	MyProcPid = (int) getpid();
	IsUnderPostmaster = false;
	MemoryContextInit();
	InitializeLatchSupport();
	InitLatch(&test_latch);

	test_wait_set = CreateWaitEventSet(TopMemoryContext, 1);
	AddWaitEventToSet(test_wait_set, WL_LATCH_SET, PGINVALID_SOCKET,
					  &test_latch, NULL);

	if (pthread_create(&setter, NULL, setter_thread, NULL) != 0)
		fail();

	for (iter = 0; iter < LATCH_TEST_ITERATIONS; iter++)
	{
		int			rc;

		ResetLatch(&test_latch);
		__atomic_store_n(&test_done, 0, __ATOMIC_RELEASE);
		__atomic_store_n(&test_delay, iter % LATCH_TEST_DELAY_RANGE, __ATOMIC_RELAXED);
		__atomic_store_n(&test_go, 1, __ATOMIC_RELEASE);

		rc = WaitEventSetWait(test_wait_set, LATCH_TEST_TIMEOUT_MS,
							  &event, 1, WAIT_EVENT_INTERCONNECT);

		if (rc == 0)
		{
			/*
			 * The setter may simply not have been scheduled before the
			 * timeout.  But if it completed, the latch was set without
			 * waking the waiter.
			 */
			int			done = __atomic_load_n(&test_done, __ATOMIC_ACQUIRE);

			if (done)
				printf("latch timeout at iter %d delay %d\n", iter, test_delay);
			assert_true(!done);
		}
		else
			assert_true(event.events & WL_LATCH_SET);

		while (!__atomic_load_n(&test_done, __ATOMIC_ACQUIRE))
			pg_spin_delay();
	}

	__atomic_store_n(&test_stop, 1, __ATOMIC_RELEASE);
	pthread_join(setter, NULL);

	FreeWaitEventSet(test_wait_set);
}

int
main(int argc, char *argv[])
{
	cmockery_parse_arguments(argc, argv);

	const UnitTest tests[] = {
		unit_test(test__latch_set_wakes_waiter)
	};

	return run_tests(tests);
}
