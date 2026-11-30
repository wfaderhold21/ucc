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
