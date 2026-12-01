/**
 * Copyright (c) 2025, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * See file LICENSE for terms.
 */

#include "../common/test_ucc.h"
#include <cstdlib>
#include <cstring>

/* Core level tests for the transport agnostic external resources API
   (ucc_context_params_t::ext_resources). All resources used here carry an
   unknown transport family ("dummy"), so no component is expected to adopt
   them: the tests only cover the core behavior - validation, the
   UCC_EXT_RESOURCES knob and the REQUIRED flag handling. */

typedef struct {
    int magic;
} dummy_ext_desc_t;

class test_ext_resources : public ucc::test {
public:
    ucc_lib_h            lib_h;
    ucc_context_config_h ctx_config;

    /* The UCC_EXT_RESOURCES knob is read by ucc_context_config_read, so it
       must be set before the context config is read. */
    void init_lib(bool knob_on)
    {
        ucc_lib_config_h lib_config;
        ucc_lib_params_t lib_params;

        if (knob_on) {
            setenv("UCC_EXT_RESOURCES", "y", 1);
        } else {
            unsetenv("UCC_EXT_RESOURCES");
        }
        ASSERT_EQ(UCC_OK, ucc_lib_config_read(NULL, NULL, &lib_config));
        lib_params.mask        = UCC_LIB_PARAM_FIELD_THREAD_MODE;
        lib_params.thread_mode = UCC_THREAD_SINGLE;
        ASSERT_EQ(UCC_OK, ucc_init(&lib_params, lib_config, &lib_h));
        ucc_lib_config_release(lib_config);
        ASSERT_EQ(UCC_OK, ucc_context_config_read(lib_h, NULL, &ctx_config));
    }

    void release_lib()
    {
        ucc_context_config_release(ctx_config);
        EXPECT_EQ(UCC_OK, ucc_finalize(lib_h));
        unsetenv("UCC_EXT_RESOURCES");
    }

    static void make_resource(ucc_ext_resource_t *r, const void *desc,
                              size_t desc_size, uint32_t flags,
                              const char *transport = "dummy",
                              uint32_t type = 1)
    {
        r->transport = transport;
        r->type      = type;
        r->flags     = flags;
        r->desc      = desc;
        r->desc_size = desc_size;
    }

    static void fill_params(ucc_context_params_t *p,
                            const ucc_ext_resource_t *res, uint32_t n)
    {
        memset(p, 0, sizeof(*p));
        p->mask = UCC_CONTEXT_PARAM_FIELD_TYPE;
        p->type = UCC_CONTEXT_EXCLUSIVE;
        if (NULL != res) {
            p->mask |= UCC_CONTEXT_PARAM_FIELD_EXT_RESOURCES;
            p->ext_resources.resources   = res;
            p->ext_resources.n_resources = n;
        }
    }

    static uint64_t query_adopted(ucc_context_h ctx)
    {
        ucc_context_attr_t attr;

        memset(&attr, 0, sizeof(attr));
        attr.mask = UCC_CONTEXT_ATTR_FIELD_EXT_RESOURCES_ADOPTED;
        if (UCC_OK != ucc_context_get_attr(ctx, &attr)) {
            return (uint64_t)-1;
        }
        return attr.ext_resources_adopted;
    }
};

UCC_TEST_F(test_ext_resources, knob_off_ignored)
{
    dummy_ext_desc_t     desc = {0x1234};
    ucc_ext_resource_t   r;
    ucc_context_params_t p;
    ucc_context_h        ctx;

    init_lib(false);
    make_resource(&r, &desc, sizeof(desc), 0);
    fill_params(&p, &r, 1);
    ASSERT_EQ(UCC_OK, ucc_context_create(lib_h, &p, ctx_config, &ctx));
    EXPECT_EQ((uint64_t)0, query_adopted(ctx));
    EXPECT_EQ(UCC_OK, ucc_context_destroy(ctx));
    release_lib();
}

UCC_TEST_F(test_ext_resources, knob_off_required_fails)
{
    dummy_ext_desc_t     desc = {0x1234};
    ucc_ext_resource_t   r;
    ucc_context_params_t p;
    ucc_context_h        ctx;

    init_lib(false);
    make_resource(&r, &desc, sizeof(desc), UCC_EXT_RESOURCE_FLAG_REQUIRED);
    fill_params(&p, &r, 1);
    EXPECT_EQ(UCC_ERR_NOT_SUPPORTED,
              ucc_context_create(lib_h, &p, ctx_config, &ctx));
    release_lib();
}

UCC_TEST_F(test_ext_resources, knob_on_unknown_ignored)
{
    dummy_ext_desc_t     desc = {0x1234};
    ucc_ext_resource_t   r;
    ucc_context_params_t p;
    ucc_context_h        ctx;

    init_lib(true);
    make_resource(&r, &desc, sizeof(desc), 0);
    fill_params(&p, &r, 1);
    ASSERT_EQ(UCC_OK, ucc_context_create(lib_h, &p, ctx_config, &ctx));
    EXPECT_EQ((uint64_t)0, query_adopted(ctx));
    EXPECT_EQ(UCC_OK, ucc_context_destroy(ctx));
    release_lib();
}

UCC_TEST_F(test_ext_resources, knob_on_unknown_required_fails)
{
    dummy_ext_desc_t     desc = {0x1234};
    ucc_ext_resource_t   r;
    ucc_context_params_t p;
    ucc_context_h        ctx;

    init_lib(true);
    make_resource(&r, &desc, sizeof(desc), UCC_EXT_RESOURCE_FLAG_REQUIRED);
    fill_params(&p, &r, 1);
    EXPECT_EQ(UCC_ERR_NOT_SUPPORTED,
              ucc_context_create(lib_h, &p, ctx_config, &ctx));
    release_lib();
}

UCC_TEST_F(test_ext_resources, invalid_params)
{
    dummy_ext_desc_t     desc = {0x1234};
    ucc_ext_resource_t   r;
    ucc_context_params_t p;
    ucc_context_h        ctx;

    init_lib(true);

    /* too many resources */
    make_resource(&r, &desc, sizeof(desc), 0);
    fill_params(&p, &r, 1);
    p.ext_resources.n_resources = UCC_EXT_RESOURCES_MAX + 1;
    EXPECT_EQ(UCC_ERR_INVALID_PARAM,
              ucc_context_create(lib_h, &p, ctx_config, &ctx));

    /* NULL transport */
    make_resource(&r, &desc, sizeof(desc), 0, NULL);
    fill_params(&p, &r, 1);
    EXPECT_EQ(UCC_ERR_INVALID_PARAM,
              ucc_context_create(lib_h, &p, ctx_config, &ctx));

    /* NULL desc */
    make_resource(&r, NULL, sizeof(desc), 0);
    fill_params(&p, &r, 1);
    EXPECT_EQ(UCC_ERR_INVALID_PARAM,
              ucc_context_create(lib_h, &p, ctx_config, &ctx));

    /* resources array is NULL but n_resources > 0 */
    fill_params(&p, (const ucc_ext_resource_t *)0x1, 1);
    p.ext_resources.resources = NULL;
    EXPECT_EQ(UCC_ERR_INVALID_PARAM,
              ucc_context_create(lib_h, &p, ctx_config, &ctx));

    /* the same invalid input is rejected with the knob off as well */
    release_lib();
    init_lib(false);
    make_resource(&r, &desc, sizeof(desc), 0);
    fill_params(&p, &r, 1);
    p.ext_resources.n_resources = UCC_EXT_RESOURCES_MAX + 1;
    EXPECT_EQ(UCC_ERR_INVALID_PARAM,
              ucc_context_create(lib_h, &p, ctx_config, &ctx));
    release_lib();
}

UCC_TEST_F(test_ext_resources, attr_query)
{
    ucc_context_params_t p;
    ucc_context_h        ctx;

    init_lib(true);
    fill_params(&p, NULL, 0);
    ASSERT_EQ(UCC_OK, ucc_context_create(lib_h, &p, ctx_config, &ctx));
    EXPECT_EQ((uint64_t)0, query_adopted(ctx));
    EXPECT_EQ(UCC_OK, ucc_context_destroy(ctx));
    release_lib();
}

#ifdef HAVE_UCX
/* TL/UCP level tests: the "application" owns the ucp_context and, for
   one-sided, the memory registrations. */

static uint64_t proc_adopted(UccProcess_h &p)
{
    ucc_context_attr_t attr;

    memset(&attr, 0, sizeof(attr));
    attr.mask = UCC_CONTEXT_ATTR_FIELD_EXT_RESOURCES_ADOPTED;
    if (UCC_OK != ucc_context_get_attr(p->ctx_h, &attr)) {
        return (uint64_t)-1;
    }
    return attr.ext_resources_adopted;
}

static void run_allreduce(UccTeam_h &team)
{
    const int                         cnt = 8;
    int                               n   = team->procs.size();
    std::vector<std::vector<int32_t>> buf(n, std::vector<int32_t>(cnt, 1));
    std::vector<ucc_coll_args_t>      args(n);
    std::vector<ucc_coll_req_h>       reqs;
    bool                              done = false;

    for (int i = 0; i < n; i++) {
        ucc_coll_req_h r;

        memset(&args[i], 0, sizeof(args[i]));
        args[i].coll_type            = UCC_COLL_TYPE_ALLREDUCE;
        args[i].op                   = UCC_OP_SUM;
        args[i].src.info.buffer      = buf[i].data();
        args[i].src.info.count       = cnt;
        args[i].src.info.datatype    = UCC_DT_INT32;
        args[i].src.info.mem_type    = UCC_MEMORY_TYPE_HOST;
        args[i].dst.info.buffer      = buf[i].data();
        args[i].dst.info.count       = cnt;
        args[i].dst.info.datatype    = UCC_DT_INT32;
        args[i].dst.info.mem_type    = UCC_MEMORY_TYPE_HOST;
        ASSERT_EQ(UCC_OK,
                  ucc_collective_init(&args[i], &r, team->procs[i].team));
        reqs.push_back(r);
    }
    for (auto r : reqs) {
        ASSERT_EQ(UCC_OK, ucc_collective_post(r));
    }
    while (!done) {
        done = true;
        for (auto r : reqs) {
            ucc_status_t st = ucc_collective_test(r);
            ASSERT_GE(st, 0);
            if (UCC_OK != st) {
                done = false;
            }
        }
        if (!done) {
            team->progress();
        }
    }
    for (auto r : reqs) {
        EXPECT_EQ(UCC_OK, ucc_collective_finalize(r));
    }
    for (int i = 0; i < n; i++) {
        for (int j = 0; j < cnt; j++) {
            EXPECT_EQ(buf[i][j], n) << "rank " << i << " elem " << j;
        }
    }
}

/* The context is borrowed and TL/UCP builds its own worker on top of it. */
UCC_TEST_F(test_ext_resources, ucx_ctx_adopted)
{
    UccJob job(4, UccJob::UCC_JOB_CTX_GLOBAL_EXT_UCX);

    for (auto &p : job.procs) {
        EXPECT_EQ((uint64_t)UCC_BIT(0), proc_adopted(p));
    }
    UccTeam_h team = job.create_team(job.n_procs);
    run_allreduce(team);
}

/* A context without the features TL/UCP needs must not be adopted, and the
   collective must still work through the context UCC creates itself. */
UCC_TEST_F(test_ext_resources, ucx_ctx_missing_features)
{
    UccExtUcxOpts opts;

    opts.features = UCP_FEATURE_TAG;
    UccJob        job(4, UccJob::UCC_JOB_CTX_GLOBAL_EXT_UCX,
                      ucc_job_env_t(), &opts);

    for (auto &p : job.procs) {
        EXPECT_EQ((uint64_t)0, proc_adopted(p));
    }
    UccTeam_h team = job.create_team(job.n_procs);
    run_allreduce(team);
}

/* With the knob off the resources must be ignored completely. */
UCC_TEST_F(test_ext_resources, ucx_ctx_knob_off)
{
    UccExtUcxOpts opts;

    opts.set_knob = false;
    UccJob        job(4, UccJob::UCC_JOB_CTX_GLOBAL_EXT_UCX,
                      ucc_job_env_t(), &opts);

    for (auto &p : job.procs) {
        EXPECT_EQ((uint64_t)0, proc_adopted(p));
    }
    UccTeam_h team = job.create_team(job.n_procs);
    run_allreduce(team);
}

/* The one-sided case: both the context and the resolver must be adopted,
   otherwise the test below would silently run on the mem_params path. */
UCC_TEST_F(test_ext_resources, ucx_mem_resolver_adopted)
{
    UccExtUcxOpts opts;

    opts.onesided = true;
    UccJob        job(4, UccJob::UCC_JOB_CTX_GLOBAL_EXT_UCX_ONESIDED,
                      ucc_job_env_t(), &opts);

    for (auto &p : job.procs) {
        EXPECT_EQ((uint64_t) (UCC_BIT(0) | UCC_BIT(1)), proc_adopted(p));
    }
    UccTeam_h team = job.create_team(job.n_procs);
    run_allreduce(team);
}

/* A resolver without an adopted context is useless and must not be adopted:
   its packed keys belong to a context UCC has no endpoint on. */
UCC_TEST_F(test_ext_resources, ucx_mem_resolver_requires_ctx)
{
    UccExtUcxOpts opts;

    opts.onesided      = true;
    opts.ctx_desc_size = sizeof(ucc_ext_ucx_context_t) - 1;
    UccJob        job(4, UccJob::UCC_JOB_CTX_GLOBAL_EXT_UCX_ONESIDED,
                      ucc_job_env_t(), &opts);

    for (auto &p : job.procs) {
        EXPECT_EQ((uint64_t)0, proc_adopted(p));
    }
    UccTeam_h team = job.create_team(job.n_procs);
    run_allreduce(team);
}
#endif /* HAVE_UCX */
