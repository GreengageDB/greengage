#!/usr/bin/env sh
# Fail closed if a pure Flight runtime object links to backend error/allocation.
set -eu
symbols=$(nm -u "$@")
forbidden=$(printf '%s\n' "$symbols" | awk '
  $NF ~ /^_?(errstart|errfinish|elog_start|elog_finish|palloc|palloc0|palloc_extended|pstrdup|pnstrdup|repalloc|repalloc_huge|pfree|MemoryContextAlloc|MemoryContextAllocZero|MemoryContextAllocExtended|MemoryContextAllocHuge|CurrentMemoryContext|CurrentResourceOwner|ProcessInterrupts|pg_re_throw|PG_exception_stack|CopyErrorData|FlushErrorState)$/ { print }
')
if test -n "$forbidden"; then
  printf '%s\n' 'Flight C++ runtime must not reference PostgreSQL APIs:' "$forbidden" >&2
  exit 1
fi
