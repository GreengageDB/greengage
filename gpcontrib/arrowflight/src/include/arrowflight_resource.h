/* Backend-only ownership and admission control for Arrow Flight resources. */
#ifndef ARROWFLIGHT_RESOURCE_H
#define ARROWFLIGHT_RESOURCE_H

#include "postgres.h"
#include "utils/resowner.h"

void af_resource_init(void);
void af_resource_abort(ResourceOwner owner);
/* -1 outside owner cleanup; otherwise shared remaining RPC budget (ms). */
int af_resource_cleanup_remaining_ms(void);
bool af_resource_is_registered(const void *resource);
void *af_resource_reserve(int max_batch_bytes, bool writer);
void af_resource_release(void *reservation);
int64 af_resource_memory_budget(void *reservation);

#endif
