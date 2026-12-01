# Sharing application-owned UCX resources with UCC

An application that already runs UCX normally has a `ucp_context` of its own
before it calls `ucc_context_create()`. Handing that context to UCC lets
`tl/ucp` create its worker on it and, more importantly, unpack the rkeys the
application packed with `ucp_rkey_pack()` on an **endpoint of the very context
that packed them**.

That last part is the reason this exists. A packed rkey names a memory
registration in the MD instance of the context that produced it. If UCC
unpacks such a key on an endpoint of a *different* `ucp_context`, the key is
resolved against that context's MDs, and the operation is rejected by the
wrong MD - `ucp_atomic_post` on an application-packed key fails with
`UCS_ERR_INVALID_PARAMETER`. This is why an OpenSHMEM `scoll/ucc` atomic
could not use the symmetric memory registered by `spml/ucx`: the keys came
from the SPML context, and UCC had created its own.

Everything here is opt-in. With the knob off, UCC behaves exactly as before.

## Enabling

```
UCC_EXT_RESOURCES=y            # environment or UCC configuration file
```

Default is `n`: resources offered by the application are ignored (and
`ucc_context_create()` fails with `UCC_ERR_NOT_SUPPORTED` only if a resource
was explicitly marked `UCC_EXT_RESOURCE_FLAG_REQUIRED`). A component that
does not know a transport simply ignores what is offered; nothing is adopted
unless a component claims it.

## API

The generic part lives in `ucc/api/ucc.h`:

```c
ucc_context_params_t params = {0};
ucc_ext_resource_t   resources[2];

params.mask                       = UCC_CONTEXT_PARAM_FIELD_OOB |
                                    UCC_CONTEXT_PARAM_FIELD_EXT_RESOURCES;
params.ext_resources.resources    = resources;
params.ext_resources.n_resources  = 2;
```

Each `ucc_ext_resource_t` is a `(transport, type)` pair plus an opaque
descriptor (`desc`, `desc_size`) and `flags` (`UCC_EXT_RESOURCE_FLAG_REQUIRED`
to make adoption a hard requirement). At most `UCC_EXT_RESOURCES_MAX` (64)
resources may be offered; `transport` and `desc` must not be `NULL`, and a
malformed array is rejected with `UCC_ERR_INVALID_PARAM`. Nothing rejects an
unknown transport or type - it is simply never adopted.

Which resources were adopted is reported through
`ucc_context_get_attr()` with `UCC_CONTEXT_ATTR_FIELD_EXT_RESOURCES_ADOPTED`:
`ext_resources_adopted` is a bitmask over the index in the offered array, so
an application can confirm that the fast path it asked for is the path it
got, instead of silently running on a private context.

The UCX-specific descriptors are in `ucc/api/ucc_ext_ucx.h`, which an
application includes in addition to `ucc/api/ucc.h`. It defines
`UCC_EXT_TRANSPORT_UCX`, `UCC_EXT_UCX_CONTEXT`, `UCC_EXT_UCX_MEM_RESOLVER`,
and the two descriptor types. `ucc/api/ucc.h` itself never mentions a UCX
type, so `libucc` keeps UCX out of its public interface.

## What has to be true for a context to be adopted

`tl/ucp` adopts an offered `ucp_context` only if all of the following hold;
otherwise it warns and creates its own, and the collective still works:

- the descriptor is at least `sizeof(ucc_ext_ucx_context_t)` and carries a
  non-`NULL` `ucp_context`;
- `ucp_features` covers `UCP_FEATURE_TAG | UCP_FEATURE_RMA |
  UCP_FEATURE_AMO64`, plus `UCP_FEATURE_EXPORTED_MEMH` when
  `UCC_TL_UCP_EXPORTED_MEMORY_HANDLE=y`. `UCP_FEATURE_AM` is not required:
  UCC never calls `ucp_am_*`;
- if the context is being created with `UCC_THREAD_MULTIPLE`, the
  application created it with `ucp_params.mt_workers_shared = 1` and says so
  with `UCC_EXT_UCX_CTX_FLAG_MT_WORKERS_SHARED`.

A `UCC_EXT_UCX_MEM_RESOLVER` is adopted only together with an adopted
context: a resolver is meaningless on its own, since the keys it hands out
could not be unpacked on any endpoint UCC owns. The resolver is called with
the peer's context endpoint and a local address, and returns the peer's
address, the packed key, and the segment the key belongs to. When no resolver
is adopted, the `UCC_CONTEXT_PARAM_FIELD_MEM_PARAMS` registration path is
used, exactly as before.

## Ownership and teardown

- UCC **never** calls `ucp_cleanup()` on a borrowed context, on any path,
  including every failure path of `ucc_context_create()`. The application
  created it and destroys it, after `ucc_context_destroy()`.
- The resources are only read during `ucc_context_create()`. They may be
  stack variables; UCC copies everything it needs and clears
  `params.ext_resources` **and the `UCC_CONTEXT_PARAM_FIELD_EXT_RESOURCES`
  bit of `params.mask`** before returning, so a caller can never observe a
  dangling pointer through the retained parameters. It also cannot ask the
  parameters afterwards whether it offered them — a consumer that logs that
  decision has to record it in a local before the call — and adoption is
  queried with `UCC_CONTEXT_ATTR_FIELD_EXT_RESOURCES_ADOPTED`. The resolver callback and
  its `arg`, once adopted, must stay valid until `ucc_context_destroy()` -
  they are called during collective initialization, not just at create.
- The context's service worker, its progress and its team bookkeeping stay
  UCC-owned. Sharing the context means sharing the UCX context object, not
  the worker: UCC creates `ucp_worker`s on it and never uses an application
  worker, endpoint or tag namespace.

## What is not shared

A borrowed context was configured by somebody else, so per-context UCC
settings that would have to be applied at `ucp_init` time cannot be applied.
`UCC_TL_UCP_NET_DEVICES` and `UCC_TL_UCP_MEMTYPE_COPY_ENABLE` are ignored for
a borrowed context and `tl/ucp` warns about it. If those matter in your
configuration, do not share the context.

Atomicity is per worker: an atomic issued by UCC and an atomic issued by the
application against the *same word* are not atomic with respect to each other
because they go through different workers. UCC's own scratch (`pSync`) is
touched only by UCC, so this does not affect UCC algorithms, but an
application should not mix the two on one location.

## How to verify

```
make -C test/gtest test GTEST_ARGS="--gtest_filter=*ext_resources*"
```

covers the knob on/off behaviour, the `REQUIRED` failure paths, parameter
validation, the attribute query, adoption of an application context,
fallback when the offered context lacks a required feature, that a resolver
without a context is never adopted, and - in `ucx_mem_resolver_adopted` - that
a one-sided context really does adopt *both* resources, so the alltoall below
cannot quietly fall back to the `mem_params` path.
`test_alltoall_0.single_onesided_ext_ucx` runs a one-sided alltoall whose
puts and atomics use application-packed keys on the shared context; compare
it with `test_alltoall_0.single_onesided`, which is the same test with UCC
registering the memory itself.

At `UCC_LOG_LEVEL=debug`, a borrowed context logs
`using external ucp_context`, an adopted resolver logs
`mem_params registration skipped: external mem resolver`, and the adopted
mask is logged as `ext resources adopted mask 0x...`.
