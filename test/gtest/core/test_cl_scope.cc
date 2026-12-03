/**
 * Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * See file LICENSE for terms.
 */

extern "C" {
#include "core/ucc_context.h"
#include "components/cl/ucc_cl.h"
}
#include <common/test_ucc.h>
#include <algorithm>
#include <set>
#include <string>
#include <vector>

class test_cl_scope : public ucc::test {
  public:
    void check_scopes(const char *cls)
    {
        ucc_job_env_t  env = {{"UCC_CLS", cls}};
        UccJob         job(2, UccJob::UCC_JOB_CTX_GLOBAL, env);
        ucc_context_t *ctx = (ucc_context_t *)job.procs[0]->ctx_h;
        std::set<int>  seen;
        std::vector<std::pair<std::string, int>> v;

        ASSERT_GT(ctx->n_cl_ctx, 0u);
        for (unsigned i = 0; i < ctx->n_cl_ctx; i++) {
            int s = ctx->cl_ctx[i]->scope;
            EXPECT_GE(s, 0);
            EXPECT_LT(s, UCC_TEAM_SCOPE_MAX_CLS);
            EXPECT_NE(s, UCC_TEAM_SCOPE_CORE);
            EXPECT_TRUE(seen.insert(s).second) << "duplicate scope " << s;
            v.push_back({UCC_CL_CTX_IFACE(ctx->cl_ctx[i])->super.name, s});
        }
        /* scopes follow name order */
        std::sort(v.begin(), v.end());
        for (unsigned i = 0; i < v.size(); i++) {
            EXPECT_EQ((int)i, v[i].second) << v[i].first;
        }
    }
};

UCC_TEST_F(test_cl_scope, basic)
{
    check_scopes("basic");
}

UCC_TEST_F(test_cl_scope, basic_hier)
{
    check_scopes("basic,hier");
}

UCC_TEST_F(test_cl_scope, order_independent)
{
    check_scopes("hier,basic");
}

UCC_TEST_F(test_cl_scope, all)
{
    check_scopes("all");
}
