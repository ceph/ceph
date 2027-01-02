// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "rgw_iam_policy.h"

#include <string>

#include <boost/intrusive_ptr.hpp>
#include <boost/optional.hpp>

#include <gtest/gtest.h>

#include "rgw_sal_store.h"

#include "include/stringify.h"
#include "common/ceph_context.h"
#include "rgw_auth.h"
#include "rgw_iam_managed_policy.h"
#include "rgw_op.h"
#include "rgw_process_env.h"
#include "rgw_pubsub.h"
#include "rgw_rest_pubsub.h"
#include "rgw_sal_config.h"

using std::string;

using boost::container::flat_set;
using boost::intrusive_ptr;
using boost::none;

using rgw::auth::Identity;
using rgw::auth::Principal;
using rgw::auth::PrincipalIdentity;

using rgw::ARN;
using rgw::IAM::Effect;
using rgw::IAM::Environment;
using rgw::Partition;
using rgw::IAM::Policy;
using rgw::IAM::Condition;
using rgw::IAM::s3All;
using rgw::IAM::s3objectlambdaAll;
using rgw::IAM::s3GetAccelerateConfiguration;
using rgw::IAM::s3GetBucketAcl;
using rgw::IAM::s3GetBucketOwnershipControls;
using rgw::IAM::s3GetBucketCORS;
using rgw::IAM::s3GetBucketLocation;
using rgw::IAM::s3GetBucketLogging;
using rgw::IAM::s3GetBucketNotification;
using rgw::IAM::s3GetBucketPolicy;
using rgw::IAM::s3GetBucketPolicyStatus;
using rgw::IAM::s3GetBucketPublicAccessBlock;
using rgw::IAM::s3GetBucketEncryption;
using rgw::IAM::s3GetBucketRequestPayment;
using rgw::IAM::s3GetBucketTagging;
using rgw::IAM::s3GetBucketVersioning;
using rgw::IAM::s3GetBucketWebsite;
using rgw::IAM::s3GetLifecycleConfiguration;
using rgw::IAM::s3GetObject;
using rgw::IAM::s3GetObjectAcl;
using rgw::IAM::s3GetObjectVersionAcl;
using rgw::IAM::s3GetObjectTorrent;
using rgw::IAM::s3GetObjectTagging;
using rgw::IAM::s3GetObjectVersion;
using rgw::IAM::s3GetObjectVersionTagging;
using rgw::IAM::s3GetObjectVersionTorrent;
using rgw::IAM::s3GetObjectAttributes;
using rgw::IAM::s3GetObjectVersionAttributes;
using rgw::IAM::s3GetPublicAccessBlock;
using rgw::IAM::s3GetReplicationConfiguration;
using rgw::IAM::s3GetObjectVersionForReplication;
using rgw::IAM::s3ListAllMyBuckets;
using rgw::IAM::s3ListBucket;
using rgw::IAM::s3ListBucketMultipartUploads;
using rgw::IAM::s3ListBucketVersions;
using rgw::IAM::s3ListMultipartUploadParts;
using rgw::IAM::None;
using rgw::IAM::s3PutBucketAcl;
using rgw::IAM::s3PutBucketPolicy;
using rgw::IAM::s3GetBucketObjectLockConfiguration;
using rgw::IAM::s3GetObjectRetention;
using rgw::IAM::s3GetObjectLegalHold;
using rgw::IAM::s3DescribeJob;
using rgw::IAM::s3GetAccountPublicAccessBlock;
using rgw::IAM::s3objectlambdaGetObject;
using rgw::IAM::s3objectlambdaListBucket;
using rgw::IAM::iamGenerateCredentialReport;
using rgw::IAM::iamGenerateServiceLastAccessedDetails;
using rgw::IAM::iamGetUserPolicy;
using rgw::IAM::iamGetRole;
using rgw::IAM::iamGetRolePolicy;
using rgw::IAM::iamGetOIDCProvider;
using rgw::IAM::iamGetUser;
using rgw::IAM::iamListUserPolicies;
using rgw::IAM::iamListAttachedUserPolicies;
using rgw::IAM::iamListRoles;
using rgw::IAM::iamListRolePolicies;
using rgw::IAM::iamListAttachedRolePolicies;
using rgw::IAM::iamListOIDCProviders;
using rgw::IAM::iamListRoleTags;
using rgw::IAM::iamListUsers;
using rgw::IAM::iamListAccessKeys;
using rgw::IAM::iamGetGroup;
using rgw::IAM::iamListGroups;
using rgw::IAM::iamListGroupsForUser;
using rgw::IAM::iamGetGroupPolicy;
using rgw::IAM::iamListGroupPolicies;
using rgw::IAM::iamListAttachedGroupPolicies;
using rgw::IAM::iamSimulateCustomPolicy;
using rgw::IAM::iamSimulatePrincipalPolicy;
using rgw::IAM::iamGetAccountSummary;
using rgw::IAM::snsGetTopicAttributes;
using rgw::IAM::snsListTopics;
using rgw::Service;
using rgw::IAM::TokenID;
using rgw::IAM::Version;
using rgw::IAM::Action_t;
using rgw::IAM::NotAction_t;
using rgw::IAM::iamCreateRole;
using rgw::IAM::iamDeleteRole;
using rgw::IAM::iamAll;
using rgw::IAM::stsAll;
using rgw::IAM::snsAll;
using rgw::IAM::organizationsAll;
using rgw::IAM::s3vectorsAll;
using rgw::IAM::allCount;

using rgw::IAM::s3AllValue;
using rgw::IAM::s3objectlambdaAllValue;
using rgw::IAM::iamAllValue;
using rgw::IAM::stsAllValue;
using rgw::IAM::snsAllValue;
using rgw::IAM::organizationsAllValue;
using rgw::IAM::allValue;

using rgw::IAM::get_managed_policy;

class PolicyTest : public ::testing::Test {
protected:
  intrusive_ptr<CephContext> cct;
  static const string arbitrary_tenant;
  static string example1;
  static string example2;
  static string example3;
  static string example4;
  static string example5;
  static string example6;
  static string example7;
public:
  PolicyTest() {
    cct.reset(new CephContext(CEPH_ENTITY_TYPE_CLIENT), false);
  }
};

TEST_F(PolicyTest, Parse1) {
  boost::optional<Policy> p;

  ASSERT_NO_THROW(p = Policy(cct.get(), &arbitrary_tenant, example1, true));
  ASSERT_TRUE(p);

  EXPECT_EQ(p->text, example1);
  EXPECT_EQ(p->version, Version::v2012_10_17);
  EXPECT_FALSE(p->id);
  EXPECT_FALSE(p->statements[0].sid);
  EXPECT_FALSE(p->statements.empty());
  EXPECT_EQ(p->statements.size(), 1U);
  EXPECT_TRUE(p->statements[0].princ.empty());
  EXPECT_TRUE(p->statements[0].noprinc.empty());
  EXPECT_EQ(p->statements[0].effect, Effect::Allow);
  Action_t act;
  act[s3ListBucket] = 1;
  EXPECT_EQ(p->statements[0].action, act);
  EXPECT_EQ(p->statements[0].notaction, None);
  ASSERT_FALSE(p->statements[0].resource.empty());
  ASSERT_EQ(p->statements[0].resource.size(), 1U);
  EXPECT_EQ(p->statements[0].resource.begin()->partition, Partition::aws);
  EXPECT_EQ(p->statements[0].resource.begin()->service, Service::s3);
  EXPECT_TRUE(p->statements[0].resource.begin()->region.empty());
  EXPECT_EQ(p->statements[0].resource.begin()->account, arbitrary_tenant);
  EXPECT_EQ(p->statements[0].resource.begin()->resource, "example_bucket");
  EXPECT_TRUE(p->statements[0].notresource.empty());
  EXPECT_TRUE(p->statements[0].conditions.empty());
}

TEST_F(PolicyTest, Eval1) {
  auto p  = Policy(cct.get(), &arbitrary_tenant, example1, true);
  Environment e;
  boost::optional<Principal> principal;

  ARN arn1(Partition::aws, Service::s3,
		       "", arbitrary_tenant, "example_bucket");
  EXPECT_EQ(p.eval(e, none, s3ListBucket, arn1, principal),
            Effect::Allow);
  EXPECT_FALSE(principal);

  ARN arn2(Partition::aws, Service::s3,
		       "", arbitrary_tenant, "example_bucket");
  EXPECT_EQ(p.eval(e, none, s3PutBucketAcl, arn2, principal),
            Effect::Pass);

  ARN arn3(Partition::aws, Service::s3,
		       "", arbitrary_tenant, "erroneous_bucket");
  EXPECT_EQ(p.eval(e, none, s3ListBucket, arn3, principal),
            Effect::Pass);

}

TEST_F(PolicyTest, Parse2) {
  boost::optional<Policy> p;

  ASSERT_NO_THROW(p = Policy(cct.get(), &arbitrary_tenant, example2, true));
  ASSERT_TRUE(p);

  EXPECT_EQ(p->text, example2);
  EXPECT_EQ(p->version, Version::v2012_10_17);
  EXPECT_EQ(*p->id, "S3-Account-Permissions");
  ASSERT_FALSE(p->statements.empty());
  EXPECT_EQ(p->statements.size(), 1U);
  EXPECT_EQ(*p->statements[0].sid, "1");
  EXPECT_FALSE(p->statements[0].princ.empty());
  EXPECT_EQ(p->statements[0].princ.size(), 1U);
  EXPECT_EQ(*p->statements[0].princ.begin(),
	    Principal::account("ACCOUNT-ID-WITHOUT-HYPHENS"));
  EXPECT_TRUE(p->statements[0].noprinc.empty());
  EXPECT_EQ(p->statements[0].effect, Effect::Allow);
  Action_t act;
  for (auto i = 0ULL; i < s3All; i++)
    act[i] = 1;
  act[s3All] = 1;
  EXPECT_EQ(p->statements[0].action, act);
  EXPECT_EQ(p->statements[0].notaction, None);
  ASSERT_FALSE(p->statements[0].resource.empty());
  ASSERT_EQ(p->statements[0].resource.size(), 2U);
  EXPECT_EQ(p->statements[0].resource.begin()->partition, Partition::aws);
  EXPECT_EQ(p->statements[0].resource.begin()->service, Service::s3);
  EXPECT_TRUE(p->statements[0].resource.begin()->region.empty());
  EXPECT_EQ(p->statements[0].resource.begin()->account, arbitrary_tenant);
  EXPECT_EQ(p->statements[0].resource.begin()->resource, "mybucket");
  EXPECT_EQ((p->statements[0].resource.begin() + 1)->partition,
	    Partition::aws);
  EXPECT_EQ((p->statements[0].resource.begin() + 1)->service,
	    Service::s3);
  EXPECT_TRUE((p->statements[0].resource.begin() + 1)->region.empty());
  EXPECT_EQ((p->statements[0].resource.begin() + 1)->account,
	    arbitrary_tenant);
  EXPECT_EQ((p->statements[0].resource.begin() + 1)->resource, "mybucket/*");
  EXPECT_TRUE(p->statements[0].notresource.empty());
  EXPECT_TRUE(p->statements[0].conditions.empty());
}

TEST_F(PolicyTest, Eval2) {
  auto p  = Policy(cct.get(), &arbitrary_tenant, example2, true);
  Environment e;
  boost::optional<Principal> principal;

  auto trueacct = PrincipalIdentity(
    Principal::account("ACCOUNT-ID-WITHOUT-HYPHENS"));

  auto notacct = PrincipalIdentity(
    Principal::account("some-other-account"));
  for (auto i = 0ULL; i < s3All; ++i) {
    ARN arn1(Partition::aws, Service::s3,
			 "", arbitrary_tenant, "mybucket");
    EXPECT_EQ(p.eval(e, trueacct, i, arn1, principal),
              Effect::Allow);
    ASSERT_TRUE(principal);
    EXPECT_TRUE(principal->is_account());
    ARN arn2(Partition::aws, Service::s3,
			 "", arbitrary_tenant, "mybucket/myobject");
    EXPECT_EQ(p.eval(e, trueacct, i, arn2, principal),
              Effect::Allow);
    ARN arn3(Partition::aws, Service::s3,
			 "", arbitrary_tenant, "mybucket");
    EXPECT_EQ(p.eval(e, notacct, i, arn3, principal),
              Effect::Pass);
    ARN arn4(Partition::aws, Service::s3,
			 "", arbitrary_tenant, "mybucket/myobject");
    EXPECT_EQ(p.eval(e, notacct, i, arn4, principal),
              Effect::Pass);
    ARN arn5(Partition::aws, Service::s3,
			 "", arbitrary_tenant, "notyourbucket");
    EXPECT_EQ(p.eval(e, trueacct, i, arn5, principal),
              Effect::Pass);
    ARN arn6(Partition::aws, Service::s3,
			 "", arbitrary_tenant, "notyourbucket/notyourobject");
    EXPECT_EQ(p.eval(e, trueacct, i, arn6, principal),
              Effect::Pass);

  }
}

TEST_F(PolicyTest, Parse3) {
  boost::optional<Policy> p;

  ASSERT_NO_THROW(p = Policy(cct.get(), &arbitrary_tenant, example3, true));
  ASSERT_TRUE(p);

  EXPECT_EQ(p->text, example3);
  EXPECT_EQ(p->version, Version::v2012_10_17);
  EXPECT_FALSE(p->id);
  ASSERT_FALSE(p->statements.empty());
  EXPECT_EQ(p->statements.size(), 3U);

  EXPECT_EQ(*p->statements[0].sid, "FirstStatement");
  EXPECT_TRUE(p->statements[0].princ.empty());
  EXPECT_TRUE(p->statements[0].noprinc.empty());
  EXPECT_EQ(p->statements[0].effect, Effect::Allow);
  Action_t act;
  act[s3PutBucketPolicy] = 1;
  EXPECT_EQ(p->statements[0].action, act);
  EXPECT_EQ(p->statements[0].notaction, None);
  ASSERT_FALSE(p->statements[0].resource.empty());
  ASSERT_EQ(p->statements[0].resource.size(), 1U);
  EXPECT_EQ(p->statements[0].resource.begin()->partition, Partition::wildcard);
  EXPECT_EQ(p->statements[0].resource.begin()->service, Service::wildcard);
  EXPECT_EQ(p->statements[0].resource.begin()->region, "*");
  EXPECT_EQ(p->statements[0].resource.begin()->account, arbitrary_tenant);
  EXPECT_EQ(p->statements[0].resource.begin()->resource, "*");
  EXPECT_TRUE(p->statements[0].notresource.empty());
  EXPECT_TRUE(p->statements[0].conditions.empty());

  EXPECT_EQ(*p->statements[1].sid, "SecondStatement");
  EXPECT_TRUE(p->statements[1].princ.empty());
  EXPECT_TRUE(p->statements[1].noprinc.empty());
  EXPECT_EQ(p->statements[1].effect, Effect::Allow);
  Action_t act1;
  act1[s3ListAllMyBuckets] = 1;
  EXPECT_EQ(p->statements[1].action, act1);
  EXPECT_EQ(p->statements[1].notaction, None);
  ASSERT_FALSE(p->statements[1].resource.empty());
  ASSERT_EQ(p->statements[1].resource.size(), 1U);
  EXPECT_EQ(p->statements[1].resource.begin()->partition, Partition::wildcard);
  EXPECT_EQ(p->statements[1].resource.begin()->service, Service::wildcard);
  EXPECT_EQ(p->statements[1].resource.begin()->region, "*");
  EXPECT_EQ(p->statements[1].resource.begin()->account, arbitrary_tenant);
  EXPECT_EQ(p->statements[1].resource.begin()->resource, "*");
  EXPECT_TRUE(p->statements[1].notresource.empty());
  EXPECT_TRUE(p->statements[1].conditions.empty());

  EXPECT_EQ(*p->statements[2].sid, "ThirdStatement");
  EXPECT_TRUE(p->statements[2].princ.empty());
  EXPECT_TRUE(p->statements[2].noprinc.empty());
  EXPECT_EQ(p->statements[2].effect, Effect::Allow);
  Action_t act2;
  act2[s3ListMultipartUploadParts] = 1;
  act2[s3ListBucket] = 1;
  act2[s3ListBucketVersions] = 1;
  act2[s3ListAllMyBuckets] = 1;
  act2[s3ListBucketMultipartUploads] = 1;
  act2[s3GetObject] = 1;
  act2[s3GetObjectVersion] = 1;
  act2[s3GetObjectAcl] = 1;
  act2[s3GetObjectVersionAcl] = 1;
  act2[s3GetObjectTorrent] = 1;
  act2[s3GetObjectVersionTorrent] = 1;
  act2[s3GetObjectAttributes] = 1;
  act2[s3GetObjectVersionAttributes] = 1;
  act2[s3GetAccelerateConfiguration] = 1;
  act2[s3GetBucketAcl] = 1;
  act2[s3GetBucketOwnershipControls] = 1;
  act2[s3GetBucketCORS] = 1;
  act2[s3GetBucketVersioning] = 1;
  act2[s3GetBucketRequestPayment] = 1;
  act2[s3GetBucketLocation] = 1;
  act2[s3GetBucketPolicy] = 1;
  act2[s3GetBucketNotification] = 1;
  act2[s3GetBucketLogging] = 1;
  act2[s3GetBucketTagging] = 1;
  act2[s3GetBucketWebsite] = 1;
  act2[s3GetLifecycleConfiguration] = 1;
  act2[s3GetReplicationConfiguration] = 1;
  act2[s3GetObjectTagging] = 1;
  act2[s3GetObjectVersionTagging] = 1;
  act2[s3GetBucketObjectLockConfiguration] = 1;
  act2[s3GetObjectRetention] = 1;
  act2[s3GetObjectLegalHold] = 1;
  act2[s3GetBucketPolicyStatus] = 1;
  act2[s3GetBucketPublicAccessBlock] = 1;
  act2[s3GetPublicAccessBlock] = 1;
  act2[s3GetBucketEncryption] = 1;
  act2[s3GetObjectVersionForReplication] = 1;
  act2[s3GetAccountPublicAccessBlock] = 1;

  EXPECT_EQ(p->statements[2].action, act2);
  EXPECT_EQ(p->statements[2].notaction, None);
  ASSERT_FALSE(p->statements[2].resource.empty());
  ASSERT_EQ(p->statements[2].resource.size(), 2U);
  EXPECT_EQ(p->statements[2].resource.begin()->partition, Partition::aws);
  EXPECT_EQ(p->statements[2].resource.begin()->service, Service::s3);
  EXPECT_TRUE(p->statements[2].resource.begin()->region.empty());
  EXPECT_EQ(p->statements[2].resource.begin()->account, arbitrary_tenant);
  EXPECT_EQ(p->statements[2].resource.begin()->resource, "confidential-data");
  EXPECT_EQ((p->statements[2].resource.begin() + 1)->partition,
	    Partition::aws);
  EXPECT_EQ((p->statements[2].resource.begin() + 1)->service, Service::s3);
  EXPECT_TRUE((p->statements[2].resource.begin() + 1)->region.empty());
  EXPECT_EQ((p->statements[2].resource.begin() + 1)->account,
	    arbitrary_tenant);
  EXPECT_EQ((p->statements[2].resource.begin() + 1)->resource,
	    "confidential-data/*");
  EXPECT_TRUE(p->statements[2].notresource.empty());
  ASSERT_FALSE(p->statements[2].conditions.empty());
  ASSERT_EQ(p->statements[2].conditions.size(), 1U);
  EXPECT_EQ(p->statements[2].conditions[0].op, TokenID::Bool);
  EXPECT_EQ(p->statements[2].conditions[0].key, "aws:MultiFactorAuthPresent");
  EXPECT_FALSE(p->statements[2].conditions[0].ifexists);
  ASSERT_FALSE(p->statements[2].conditions[0].vals.empty());
  EXPECT_EQ(p->statements[2].conditions[0].vals.size(), 1U);
  EXPECT_EQ(p->statements[2].conditions[0].vals[0], "true");
}

TEST_F(PolicyTest, Eval3) {
  auto p  = Policy(cct.get(), &arbitrary_tenant, example3, true);
  Environment em;

  Environment tr = { { "aws:MultiFactorAuthPresent", "true" } };
  Environment fa = { { "aws:MultiFactorAuthPresent", "false" } };
  boost::optional<Principal> principal;

  Action_t s3allow;
  s3allow[s3ListMultipartUploadParts] = 1;
  s3allow[s3ListBucket] = 1;
  s3allow[s3ListBucketVersions] = 1;
  s3allow[s3ListAllMyBuckets] = 1;
  s3allow[s3ListBucketMultipartUploads] = 1;
  s3allow[s3GetObject] = 1;
  s3allow[s3GetObjectVersion] = 1;
  s3allow[s3GetObjectAcl] = 1;
  s3allow[s3GetObjectVersionAcl] = 1;
  s3allow[s3GetObjectAttributes] = 1;
  s3allow[s3GetObjectVersionAttributes] = 1;
  s3allow[s3GetObjectTorrent] = 1;
  s3allow[s3GetObjectVersionTorrent] = 1;
  s3allow[s3GetAccelerateConfiguration] = 1;
  s3allow[s3GetBucketAcl] = 1;
  s3allow[s3GetBucketOwnershipControls] = 1;
  s3allow[s3GetBucketCORS] = 1;
  s3allow[s3GetBucketVersioning] = 1;
  s3allow[s3GetBucketRequestPayment] = 1;
  s3allow[s3GetBucketLocation] = 1;
  s3allow[s3GetBucketPolicy] = 1;
  s3allow[s3GetBucketNotification] = 1;
  s3allow[s3GetBucketLogging] = 1;
  s3allow[s3GetBucketTagging] = 1;
  s3allow[s3GetBucketWebsite] = 1;
  s3allow[s3GetLifecycleConfiguration] = 1;
  s3allow[s3GetReplicationConfiguration] = 1;
  s3allow[s3GetObjectTagging] = 1;
  s3allow[s3GetObjectVersionTagging] = 1;
  s3allow[s3GetBucketObjectLockConfiguration] = 1;
  s3allow[s3GetObjectRetention] = 1;
  s3allow[s3GetObjectLegalHold] = 1;
  s3allow[s3GetBucketPolicyStatus] = 1;
  s3allow[s3GetBucketPublicAccessBlock] = 1;
  s3allow[s3GetPublicAccessBlock] = 1;
  s3allow[s3GetBucketEncryption] = 1;
  s3allow[s3GetObjectVersionForReplication] = 1;
  s3allow[s3GetAccountPublicAccessBlock] = 1;

  ARN arn1(Partition::aws, Service::s3,
		       "", arbitrary_tenant, "mybucket");
  EXPECT_EQ(p.eval(em, none, s3PutBucketPolicy, arn1, principal),
            Effect::Allow);
  EXPECT_FALSE(principal);

  ARN arn2(Partition::aws, Service::s3,
		       "", arbitrary_tenant, "mybucket");
  EXPECT_EQ(p.eval(em, none, s3PutBucketPolicy, arn2, principal),
            Effect::Allow);


  for (auto op = 0ULL; op < s3All; ++op) {
    if ((op == s3ListAllMyBuckets) || (op == s3PutBucketPolicy)) {
      continue;
    }
    ARN arn3(Partition::aws, Service::s3,
			 "", arbitrary_tenant, "confidential-data");
    EXPECT_EQ(p.eval(em, none, op, arn3, principal),
              Effect::Pass);
    ARN arn4(Partition::aws, Service::s3,
			 "", arbitrary_tenant, "confidential-data");
    EXPECT_EQ(p.eval(tr, none, op, arn4, principal),
              s3allow[op] ? Effect::Allow : Effect::Pass);
    ARN arn5(Partition::aws, Service::s3,
			 "", arbitrary_tenant, "confidential-data");
    EXPECT_EQ(p.eval(fa, none, op, arn5, principal),
              Effect::Pass);
    ARN arn6(Partition::aws, Service::s3,
			 "", arbitrary_tenant, "confidential-data/moo");
    EXPECT_EQ(p.eval(em, none, op, arn6, principal),
              Effect::Pass);
    ARN arn7(Partition::aws, Service::s3,
			 "", arbitrary_tenant, "confidential-data/moo");
    EXPECT_EQ(p.eval(tr, none, op, arn7, principal),
              s3allow[op] ? Effect::Allow : Effect::Pass);
    ARN arn8(Partition::aws, Service::s3,
			 "", arbitrary_tenant, "confidential-data/moo");
    EXPECT_EQ(p.eval(fa, none, op, arn8, principal),
              Effect::Pass);
    ARN arn9(Partition::aws, Service::s3,
			 "", arbitrary_tenant, "really-confidential-data");
    EXPECT_EQ(p.eval(em, none, op, arn9, principal),
              Effect::Pass);
    ARN arn10(Partition::aws, Service::s3,
			 "", arbitrary_tenant, "really-confidential-data");
    EXPECT_EQ(p.eval(tr, none, op, arn10, principal),
              Effect::Pass);
    ARN arn11(Partition::aws, Service::s3,
			 "", arbitrary_tenant, "really-confidential-data");
    EXPECT_EQ(p.eval(fa, none, op, arn11, principal),
	      Effect::Pass);
    ARN arn12(Partition::aws, Service::s3,
			 "", arbitrary_tenant,
			 "really-confidential-data/moo");
    EXPECT_EQ(p.eval(em, none, op, arn12, principal), Effect::Pass);
    ARN arn13(Partition::aws, Service::s3,
			 "", arbitrary_tenant,
			 "really-confidential-data/moo");
    EXPECT_EQ(p.eval(tr, none, op, arn13, principal), Effect::Pass);
    ARN arn14(Partition::aws, Service::s3,
			 "", arbitrary_tenant,
			 "really-confidential-data/moo");
    EXPECT_EQ(p.eval(fa, none, op, arn14, principal), Effect::Pass);
  }
}

TEST_F(PolicyTest, Parse4) {
  boost::optional<Policy> p;

  ASSERT_NO_THROW(p = Policy(cct.get(), &arbitrary_tenant, example4, true));
  ASSERT_TRUE(p);

  EXPECT_EQ(p->text, example4);
  EXPECT_EQ(p->version, Version::v2012_10_17);
  EXPECT_FALSE(p->id);
  EXPECT_FALSE(p->statements[0].sid);
  EXPECT_FALSE(p->statements.empty());
  EXPECT_EQ(p->statements.size(), 1U);
  EXPECT_TRUE(p->statements[0].princ.empty());
  EXPECT_TRUE(p->statements[0].noprinc.empty());
  EXPECT_EQ(p->statements[0].effect, Effect::Allow);
  Action_t act;
  act[iamCreateRole] = 1;
  EXPECT_EQ(p->statements[0].action, act);
  EXPECT_EQ(p->statements[0].notaction, None);
  ASSERT_FALSE(p->statements[0].resource.empty());
  ASSERT_EQ(p->statements[0].resource.size(), 1U);
  EXPECT_EQ(p->statements[0].resource.begin()->partition, Partition::wildcard);
  EXPECT_EQ(p->statements[0].resource.begin()->service, Service::wildcard);
  EXPECT_EQ(p->statements[0].resource.begin()->region, "*");
  EXPECT_EQ(p->statements[0].resource.begin()->account, arbitrary_tenant);
  EXPECT_EQ(p->statements[0].resource.begin()->resource, "*");
  EXPECT_TRUE(p->statements[0].notresource.empty());
  EXPECT_TRUE(p->statements[0].conditions.empty());
}

TEST_F(PolicyTest, Eval4) {
  auto p  = Policy(cct.get(), &arbitrary_tenant, example4, true);
  Environment e;
  boost::optional<Principal> principal;

  ARN arn1(Partition::aws, Service::iam,
		       "", arbitrary_tenant, "role/example_role");
  EXPECT_EQ(p.eval(e, none, iamCreateRole, arn1, principal),
            Effect::Allow);
  EXPECT_FALSE(principal);

  ARN arn2(Partition::aws, Service::iam,
		       "", arbitrary_tenant, "role/example_role");
  EXPECT_EQ(p.eval(e, none, iamDeleteRole, arn2, principal),
            Effect::Pass);
}

TEST_F(PolicyTest, Parse5) {
  boost::optional<Policy> p;

  ASSERT_NO_THROW(p = Policy(cct.get(), &arbitrary_tenant, example5, true));
  ASSERT_TRUE(p);
  EXPECT_EQ(p->text, example5);
  EXPECT_EQ(p->version, Version::v2012_10_17);
  EXPECT_FALSE(p->id);
  EXPECT_FALSE(p->statements[0].sid);
  EXPECT_FALSE(p->statements.empty());
  EXPECT_EQ(p->statements.size(), 1U);
  EXPECT_TRUE(p->statements[0].princ.empty());
  EXPECT_TRUE(p->statements[0].noprinc.empty());
  EXPECT_EQ(p->statements[0].effect, Effect::Allow);
  Action_t act;
  for (auto i = s3objectlambdaAll+1; i <= iamAll; i++)
    act[i] = 1;
  EXPECT_EQ(p->statements[0].action, act);
  EXPECT_EQ(p->statements[0].notaction, None);
  ASSERT_FALSE(p->statements[0].resource.empty());
  ASSERT_EQ(p->statements[0].resource.size(), 1U);
  EXPECT_EQ(p->statements[0].resource.begin()->partition, Partition::aws);
  EXPECT_EQ(p->statements[0].resource.begin()->service, Service::iam);
  EXPECT_EQ(p->statements[0].resource.begin()->region, "");
  EXPECT_EQ(p->statements[0].resource.begin()->account, arbitrary_tenant);
  EXPECT_EQ(p->statements[0].resource.begin()->resource, "role/example_role");
  EXPECT_TRUE(p->statements[0].notresource.empty());
  EXPECT_TRUE(p->statements[0].conditions.empty());
}

TEST_F(PolicyTest, Eval5) {
  auto p  = Policy(cct.get(), &arbitrary_tenant, example5, true);
  Environment e;
  boost::optional<Principal> principal;

  ARN arn1(Partition::aws, Service::iam,
		       "", arbitrary_tenant, "role/example_role");
  EXPECT_EQ(p.eval(e, none, iamCreateRole, arn1, principal),
            Effect::Allow);
  EXPECT_FALSE(principal);

  ARN arn2(Partition::aws, Service::iam,
		       "", arbitrary_tenant, "role/example_role");
  EXPECT_EQ(p.eval(e, none, s3ListBucket, arn2, principal),
            Effect::Pass);

  ARN arn3(Partition::aws, Service::iam,
		       "", "", "role/example_role");
  EXPECT_EQ(p.eval(e, none, iamCreateRole, arn3, principal),
            Effect::Pass);
}

TEST_F(PolicyTest, Parse6) {
  boost::optional<Policy> p;

  ASSERT_NO_THROW(p = Policy(cct.get(), &arbitrary_tenant, example6, true));
  ASSERT_TRUE(p);
  EXPECT_EQ(p->text, example6);
  EXPECT_EQ(p->version, Version::v2012_10_17);
  EXPECT_FALSE(p->id);
  EXPECT_FALSE(p->statements[0].sid);
  EXPECT_FALSE(p->statements.empty());
  EXPECT_EQ(p->statements.size(), 1U);
  EXPECT_TRUE(p->statements[0].princ.empty());
  EXPECT_TRUE(p->statements[0].noprinc.empty());
  EXPECT_EQ(p->statements[0].effect, Effect::Allow);
  Action_t act;
  for (auto i = 0U; i <= organizationsAll; i++)
    act[i] = 1;
  for (auto i = 0U; i <= s3vectorsAll; i++)
    act[i] = 1;
  EXPECT_EQ(p->statements[0].action, act);
  EXPECT_EQ(p->statements[0].notaction, None);
  ASSERT_FALSE(p->statements[0].resource.empty());
  ASSERT_EQ(p->statements[0].resource.size(), 1U);
  EXPECT_EQ(p->statements[0].resource.begin()->partition, Partition::aws);
  EXPECT_EQ(p->statements[0].resource.begin()->service, Service::iam);
  EXPECT_EQ(p->statements[0].resource.begin()->region, "");
  EXPECT_EQ(p->statements[0].resource.begin()->account, arbitrary_tenant);
  EXPECT_EQ(p->statements[0].resource.begin()->resource, "user/A");
  EXPECT_TRUE(p->statements[0].notresource.empty());
  EXPECT_TRUE(p->statements[0].conditions.empty());
}

TEST_F(PolicyTest, Eval6) {
  auto p  = Policy(cct.get(), &arbitrary_tenant, example6, true);
  Environment e;
  boost::optional<Principal> principal;

  ARN arn1(Partition::aws, Service::iam,
		       "", arbitrary_tenant, "user/A");
  EXPECT_EQ(p.eval(e, none, iamCreateRole, arn1, principal),
            Effect::Allow);
  EXPECT_FALSE(principal);

  ARN arn2(Partition::aws, Service::iam,
		       "", arbitrary_tenant, "user/A");
  EXPECT_EQ(p.eval(e, none, s3ListBucket, arn2, principal),
            Effect::Allow);
}

TEST_F(PolicyTest, Parse7) {
  boost::optional<Policy> p;

  ASSERT_NO_THROW(p = Policy(cct.get(), &arbitrary_tenant, example7, true));
  ASSERT_TRUE(p);

  EXPECT_EQ(p->text, example7);
  EXPECT_EQ(p->version, Version::v2012_10_17);
  ASSERT_FALSE(p->statements.empty());
  EXPECT_EQ(p->statements.size(), 1U);
  EXPECT_FALSE(p->statements[0].princ.empty());
  EXPECT_EQ(p->statements[0].princ.size(), 1U);
  EXPECT_TRUE(p->statements[0].noprinc.empty());
  EXPECT_EQ(p->statements[0].effect, Effect::Allow);
  Action_t act;
  act[s3ListBucket] = 1;
  EXPECT_EQ(p->statements[0].action, act);
  EXPECT_EQ(p->statements[0].notaction, None);
  ASSERT_FALSE(p->statements[0].resource.empty());
  ASSERT_EQ(p->statements[0].resource.size(), 1U);
  EXPECT_EQ(p->statements[0].resource.begin()->partition, Partition::aws);
  EXPECT_EQ(p->statements[0].resource.begin()->service, Service::s3);
  EXPECT_TRUE(p->statements[0].resource.begin()->region.empty());
  EXPECT_EQ(p->statements[0].resource.begin()->account, arbitrary_tenant);
  EXPECT_EQ(p->statements[0].resource.begin()->resource, "mybucket/*");
  EXPECT_TRUE(p->statements[0].princ.begin()->is_user());
  EXPECT_FALSE(p->statements[0].princ.begin()->is_wildcard());
  EXPECT_EQ(p->statements[0].princ.begin()->get_account(), "");
  EXPECT_EQ(p->statements[0].princ.begin()->get_id(), "A:subA");
  EXPECT_TRUE(p->statements[0].notresource.empty());
  EXPECT_TRUE(p->statements[0].conditions.empty());
}

TEST_F(PolicyTest, Eval7) {
  auto p  = Policy(cct.get(), &arbitrary_tenant, example7, true);
  Environment e;
  boost::optional<Principal> principal;

  auto subacct = PrincipalIdentity(
    Principal::user(std::move(""), "A:subA"));
  auto parentacct = PrincipalIdentity(
    Principal::user(std::move(""), "A"));
  auto sub2acct = PrincipalIdentity(
    Principal::user(std::move(""), "A:sub2A"));

  ARN arn1(Partition::aws, Service::s3,
		       "", arbitrary_tenant, "mybucket/*");
  EXPECT_EQ(p.eval(e, subacct, s3ListBucket, arn1, principal),
            Effect::Allow);
  ASSERT_TRUE(principal);
  EXPECT_TRUE(principal->is_user());

  ARN arn2(Partition::aws, Service::s3,
		       "", arbitrary_tenant, "mybucket/*");
  EXPECT_EQ(p.eval(e, parentacct, s3ListBucket, arn2, principal),
            Effect::Pass);

  ARN arn3(Partition::aws, Service::s3,
		       "", arbitrary_tenant, "mybucket/*");
  EXPECT_EQ(p.eval(e, sub2acct, s3ListBucket, arn3, principal),
            Effect::Pass);
}


class ManagedPolicyTest : public ::testing::Test {
protected:
  intrusive_ptr<CephContext> cct;
public:
  ManagedPolicyTest() {
    cct.reset(new CephContext(CEPH_ENTITY_TYPE_CLIENT), false);
  }
};

TEST_F(ManagedPolicyTest, IAMFullAccess)
{
  auto p = get_managed_policy(cct.get(), "arn:aws:iam::aws:policy/IAMFullAccess");
  ASSERT_TRUE(p);

  Action_t act = iamAllValue | organizationsAllValue;
  act[iamAll] = 1;
  act[organizationsAll] = 1;
  EXPECT_EQ(act, p->statements[0].action);
}

TEST_F(ManagedPolicyTest, IAMReadOnlyAccess)
{
  auto p = get_managed_policy(cct.get(), "arn:aws:iam::aws:policy/IAMReadOnlyAccess");
  ASSERT_TRUE(p);

  Action_t act;
  act[iamGenerateCredentialReport] = 1;
  act[iamGenerateServiceLastAccessedDetails] = 1;
  act[iamGetUserPolicy] = 1;
  act[iamGetRole] = 1;
  act[iamGetRolePolicy] = 1;
  act[iamGetOIDCProvider] = 1;
  act[iamGetUser] = 1;
  act[iamListUserPolicies] = 1;
  act[iamListAttachedUserPolicies] = 1;
  act[iamListRoles] = 1;
  act[iamListRolePolicies] = 1;
  act[iamListAttachedRolePolicies] = 1;
  act[iamListOIDCProviders] = 1;
  act[iamListRoleTags] = 1;
  act[iamListUsers] = 1;
  act[iamListAccessKeys] = 1;
  act[iamGetGroup] = 1;
  act[iamListGroups] = 1;
  act[iamListGroupsForUser] = 1;
  act[iamGetGroupPolicy] = 1;
  act[iamListGroupPolicies] = 1;
  act[iamListAttachedGroupPolicies] = 1;
  act[iamSimulateCustomPolicy] = 1;
  act[iamSimulatePrincipalPolicy] = 1;
  act[iamGetAccountSummary] = 1;

  EXPECT_EQ(act, p->statements[0].action);
}

TEST_F(ManagedPolicyTest, AmazonSNSFullAccess)
{
  auto p = get_managed_policy(cct.get(), "arn:aws:iam::aws:policy/AmazonSNSFullAccess");
  ASSERT_TRUE(p);

  Action_t act = snsAllValue;
  act[snsAll] = 1;
  EXPECT_EQ(act, p->statements[0].action);
}

TEST_F(ManagedPolicyTest, AmazonSNSReadOnlyAccess)
{
  auto p = get_managed_policy(cct.get(), "arn:aws:iam::aws:policy/AmazonSNSReadOnlyAccess");
  ASSERT_TRUE(p);

  Action_t act;
  // sns:GetTopicAttributes
  act[snsGetTopicAttributes] = 1;
  // sns:List*
  act[snsListTopics] = 1;

  EXPECT_EQ(act, p->statements[0].action);
}

TEST_F(ManagedPolicyTest, AmazonS3FullAccess)
{
  auto p = get_managed_policy(cct.get(), "arn:aws:iam::aws:policy/AmazonS3FullAccess");
  ASSERT_TRUE(p);

  Action_t act = s3AllValue | s3objectlambdaAllValue;
  act[s3All] = 1;
  act[s3objectlambdaAll] = 1;
  EXPECT_EQ(act, p->statements[0].action);
}

TEST_F(ManagedPolicyTest, AmazonS3ReadOnlyAccess)
{
  auto p = get_managed_policy(cct.get(), "arn:aws:iam::aws:policy/AmazonS3ReadOnlyAccess");
  ASSERT_TRUE(p);

  Action_t act;
  // s3:Get*
  act[s3GetObject] = 1;
  act[s3GetObjectVersion] = 1;
  act[s3GetObjectAcl] = 1;
  act[s3GetObjectVersionAcl] = 1;
  act[s3GetObjectTorrent] = 1;
  act[s3GetObjectVersionTorrent] = 1;
  act[s3GetObjectAttributes] = 1;
  act[s3GetObjectVersionAttributes] = 1;
  act[s3GetAccelerateConfiguration] = 1;
  act[s3GetBucketAcl] = 1;
  act[s3GetBucketOwnershipControls] = 1;
  act[s3GetBucketCORS] = 1;
  act[s3GetBucketVersioning] = 1;
  act[s3GetBucketRequestPayment] = 1;
  act[s3GetBucketLocation] = 1;
  act[s3GetBucketPolicy] = 1;
  act[s3GetBucketNotification] = 1;
  act[s3GetBucketLogging] = 1;
  act[s3GetBucketTagging] = 1;
  act[s3GetBucketWebsite] = 1;
  act[s3GetLifecycleConfiguration] = 1;
  act[s3GetReplicationConfiguration] = 1;
  act[s3GetObjectTagging] = 1;
  act[s3GetObjectVersionTagging] = 1;
  act[s3GetBucketObjectLockConfiguration] = 1;
  act[s3GetObjectRetention] = 1;
  act[s3GetObjectLegalHold] = 1;
  act[s3GetBucketPolicyStatus] = 1;
  act[s3GetPublicAccessBlock] = 1;
  act[s3GetBucketPublicAccessBlock] = 1;
  act[s3GetBucketEncryption] = 1;
  act[s3GetObjectVersionForReplication] = 1;
  act[s3GetAccountPublicAccessBlock] = 1;
  // s3:List*
  act[s3ListMultipartUploadParts] = 1;
  act[s3ListBucket] = 1;
  act[s3ListBucketVersions] = 1;
  act[s3ListAllMyBuckets] = 1;
  act[s3ListBucketMultipartUploads] = 1;
  // s3:Describe*
  act[s3DescribeJob] = 1;
  // s3-object-lambda:Get*
  act[s3objectlambdaGetObject] = 1;
  // s3-object-lambda:List*
  act[s3objectlambdaListBucket] = 1;
  act[s3objectlambdaAll] = 1;

  EXPECT_EQ(act, p->statements[0].action);
}

const string PolicyTest::arbitrary_tenant = "arbitrary_tenant";
string PolicyTest::example1 = R"(
{
  "Version": "2012-10-17",
  "Statement": {
    "Effect": "Allow",
    "Action": "s3:ListBucket",
    "Resource": "arn:aws:s3:::example_bucket"
  }
}
)";

string PolicyTest::example2 = R"(
{
  "Version": "2012-10-17",
  "Id": "S3-Account-Permissions",
  "Statement": [{
    "Sid": "1",
    "Effect": "Allow",
    "Principal": {"AWS": ["arn:aws:iam::ACCOUNT-ID-WITHOUT-HYPHENS:root"]},
    "Action": "s3:*",
    "Resource": [
      "arn:aws:s3:::mybucket",
      "arn:aws:s3:::mybucket/*"
    ]
  }]
}
)";

string PolicyTest::example3 = R"(
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "FirstStatement",
      "Effect": "Allow",
      "Action": ["s3:PutBucketPolicy"],
      "Resource": "*"
    },
    {
      "Sid": "SecondStatement",
      "Effect": "Allow",
      "Action": "s3:ListAllMyBuckets",
      "Resource": "*"
    },
    {
      "Sid": "ThirdStatement",
      "Effect": "Allow",
      "Action": [
	"s3:List*",
	"s3:Get*"
      ],
      "Resource": [
	"arn:aws:s3:::confidential-data",
	"arn:aws:s3:::confidential-data/*"
      ],
      "Condition": {"Bool": {"aws:MultiFactorAuthPresent": "true"}}
    }
  ]
}
)";

string PolicyTest::example4 = R"(
{
  "Version": "2012-10-17",
  "Statement": {
    "Effect": "Allow",
    "Action": "iam:CreateRole",
    "Resource": "*"
  }
}
)";

string PolicyTest::example5 = R"(
{
  "Version": "2012-10-17",
  "Statement": {
    "Effect": "Allow",
    "Action": "iam:*",
    "Resource": "arn:aws:iam:::role/example_role"
  }
}
)";

string PolicyTest::example6 = R"(
{
  "Version": "2012-10-17",
  "Statement": {
    "Effect": "Allow",
    "Action": "*",
    "Resource": "arn:aws:iam:::user/A"
  }
}
)";

string PolicyTest::example7 = R"(
{
  "Version": "2012-10-17",
  "Statement": {
    "Effect": "Allow",
    "Principal": {"AWS": ["arn:aws:iam:::user/A:subA"]},
    "Action": "s3:ListBucket",
    "Resource": "arn:aws:s3:::mybucket/*"
  }
}
)";
class IPPolicyTest : public ::testing::Test {
protected:
  intrusive_ptr<CephContext> cct;
  static const string arbitrary_tenant;
  static string ip_address_allow_example;
  static string ip_address_deny_example;
  static string ip_address_full_example;
  // 192.168.1.0/24
  const rgw::IAM::MaskedIP allowedIPv4Range = { false, rgw::IAM::Address("11000000101010000000000100000000"), 24 };
  // 192.168.1.1/32
  const rgw::IAM::MaskedIP blocklistedIPv4 = { false, rgw::IAM::Address("11000000101010000000000100000001"), 32 };
  // 2001:db8:85a3:0:0:8a2e:370:7334/128
  const rgw::IAM::MaskedIP allowedIPv6 = { true, rgw::IAM::Address("00100000000000010000110110111000100001011010001100000000000000000000000000000000100010100010111000000011011100000111001100110100"), 128 };
  // ::1
  const rgw::IAM::MaskedIP blocklistedIPv6 = { true, rgw::IAM::Address(1), 128 };
  // 2001:db8:85a3:0:0:8a2e:370:7330/124
  const rgw::IAM::MaskedIP allowedIPv6Range = { true, rgw::IAM::Address("00100000000000010000110110111000100001011010001100000000000000000000000000000000100010100010111000000011011100000111001100110000"), 124 };
public:
  IPPolicyTest() {
    cct.reset(new CephContext(CEPH_ENTITY_TYPE_CLIENT), false);
  }
};
const string IPPolicyTest::arbitrary_tenant = "arbitrary_tenant";

TEST_F(IPPolicyTest, MaskedIPOperations) {
  EXPECT_EQ(stringify(allowedIPv4Range), "192.168.1.0/24");
  EXPECT_EQ(stringify(blocklistedIPv4), "192.168.1.1/32");
  EXPECT_EQ(stringify(allowedIPv6), "2001:db8:85a3:0:0:8a2e:370:7334/128");
  EXPECT_EQ(stringify(allowedIPv6Range), "2001:db8:85a3:0:0:8a2e:370:7330/124");
  EXPECT_EQ(stringify(blocklistedIPv6), "0:0:0:0:0:0:0:1/128");
  EXPECT_EQ(allowedIPv4Range, blocklistedIPv4);
  EXPECT_EQ(allowedIPv6Range, allowedIPv6);
}

TEST_F(IPPolicyTest, asNetworkIPv4Range) {
  auto actualIPv4Range = rgw::IAM::Condition::as_network("192.168.1.0/24");
  ASSERT_TRUE(actualIPv4Range.is_initialized());
  EXPECT_EQ(*actualIPv4Range, allowedIPv4Range);
}

TEST_F(IPPolicyTest, asNetworkIPv4) {
  auto actualIPv4 = rgw::IAM::Condition::as_network("192.168.1.1");
  ASSERT_TRUE(actualIPv4.is_initialized());
  EXPECT_EQ(*actualIPv4, blocklistedIPv4);
}

TEST_F(IPPolicyTest, asNetworkIPv6Range) {
  auto actualIPv6Range = rgw::IAM::Condition::as_network("2001:db8:85a3:0:0:8a2e:370:7330/124");
  ASSERT_TRUE(actualIPv6Range.is_initialized());
  EXPECT_EQ(*actualIPv6Range, allowedIPv6Range);
}

TEST_F(IPPolicyTest, asNetworkIPv6) {
  auto actualIPv6 = rgw::IAM::Condition::as_network("2001:db8:85a3:0:0:8a2e:370:7334");
  ASSERT_TRUE(actualIPv6.is_initialized());
  EXPECT_EQ(*actualIPv6, allowedIPv6);
}

TEST_F(IPPolicyTest, asNetworkInvalid) {
  EXPECT_FALSE(rgw::IAM::Condition::as_network(""));
  EXPECT_FALSE(rgw::IAM::Condition::as_network("192.168.1.1/33"));
  EXPECT_FALSE(rgw::IAM::Condition::as_network("2001:db8:85a3:0:0:8a2e:370:7334/129"));
  EXPECT_FALSE(rgw::IAM::Condition::as_network("192.168.1.1:"));
  EXPECT_FALSE(rgw::IAM::Condition::as_network("1.2.3.10000"));
}

class DumbUser : public rgw::sal::StoreUser {
  using StoreUser::StoreUser;
  std::unique_ptr<User> clone() {
    return std::make_unique<DumbUser>(*this);
  }
  int read_attrs(const DoutPrefixProvider*, optional_yield) {
    return -ENOTSUP;
  }
  int merge_and_store_attrs(const DoutPrefixProvider*, rgw::sal::Attrs&,
			    optional_yield) {
    return -ENOTSUP;
  }
  int read_usage(const DoutPrefixProvider*, uint64_t, uint64_t, uint32_t,
		 bool*, RGWUsageIter&,
		 std::map<rgw_user_bucket, rgw_usage_log_entry>&) {
    return -ENOTSUP;
  }
  virtual int trim_usage(const DoutPrefixProvider*, uint64_t,
			 uint64_t, optional_yield) {
    return -ENOTSUP;
  }
  int load_user(const DoutPrefixProvider* dpp, optional_yield y) {
    return -ENOTSUP;
  }
  int store_user(const DoutPrefixProvider*, optional_yield, bool, RGWUserInfo*) {
    return -ENOTSUP;
  }
  int remove_user(const DoutPrefixProvider*, optional_yield) {
    return -ENOTSUP;
  }
  int verify_mfa(const std::string&, bool*, const DoutPrefixProvider*,
		 optional_yield) {
    return -ENOTSUP;
  }
  int list_groups(const DoutPrefixProvider*, optional_yield,
		  std::string_view, uint32_t, rgw::sal::GroupList&) {
    return -ENOTSUP;
  }
};

TEST_F(IPPolicyTest, IPEnvironment) {
  RGWProcessEnv penv;
  // Unfortunately RGWCivetWeb is too tightly tied to civetweb to test RGWCivetWeb::init_env.
  RGWEnv rgw_env;
  std::unique_ptr<rgw::sal::User> user = std::make_unique<DumbUser>(rgw_user());
  rgw_env.set("REMOTE_ADDR", "192.168.1.1");
  rgw_env.set("HTTP_HOST", "1.2.3.4");
  req_state rgw_req_state(cct.get(), penv, &rgw_env, 0);
  rgw_req_state.set_user(user);
  rgw_build_iam_environment(&rgw_req_state);
  auto ip = rgw_req_state.env.find("aws:SourceIp");
  ASSERT_NE(ip, rgw_req_state.env.end());
  EXPECT_EQ(ip->second, "192.168.1.1");

  ASSERT_EQ(cct.get()->_conf.set_val("rgw_remote_addr_param", "SOME_VAR"), 0);
  EXPECT_EQ(cct.get()->_conf->rgw_remote_addr_param, "SOME_VAR");
  rgw_req_state.env.clear();
  rgw_build_iam_environment(&rgw_req_state);
  ip = rgw_req_state.env.find("aws:SourceIp");
  EXPECT_EQ(ip, rgw_req_state.env.end());

  rgw_env.set("SOME_VAR", "192.168.1.2");
  rgw_req_state.env.clear();
  rgw_build_iam_environment(&rgw_req_state);
  ip = rgw_req_state.env.find("aws:SourceIp");
  ASSERT_NE(ip, rgw_req_state.env.end());
  EXPECT_EQ(ip->second, "192.168.1.2");

  ASSERT_EQ(cct.get()->_conf.set_val("rgw_remote_addr_param", "HTTP_X_FORWARDED_FOR"), 0);
  rgw_env.set("HTTP_X_FORWARDED_FOR", "192.168.1.3");
  rgw_req_state.env.clear();
  rgw_build_iam_environment(&rgw_req_state);
  ip = rgw_req_state.env.find("aws:SourceIp");
  ASSERT_NE(ip, rgw_req_state.env.end());
  EXPECT_EQ(ip->second, "192.168.1.3");

  rgw_env.set("HTTP_X_FORWARDED_FOR", "192.168.1.4, 4.3.2.1, 2001:db8:85a3:8d3:1319:8a2e:370:7348");
  rgw_req_state.env.clear();
  rgw_build_iam_environment(&rgw_req_state);
  ip = rgw_req_state.env.find("aws:SourceIp");
  ASSERT_NE(ip, rgw_req_state.env.end());
  EXPECT_EQ(ip->second, "192.168.1.4");
}

TEST_F(IPPolicyTest, ParseIPAddress) {
  boost::optional<Policy> p;

  ASSERT_NO_THROW(
    p = Policy(cct.get(), &arbitrary_tenant, ip_address_full_example, true));
  ASSERT_TRUE(p);

  EXPECT_EQ(p->text, ip_address_full_example);
  EXPECT_EQ(p->version, Version::v2012_10_17);
  EXPECT_EQ(*p->id, "S3IPPolicyTest");
  EXPECT_FALSE(p->statements.empty());
  EXPECT_EQ(p->statements.size(), 1U);
  EXPECT_EQ(*p->statements[0].sid, "IPAllow");
  EXPECT_FALSE(p->statements[0].princ.empty());
  EXPECT_EQ(p->statements[0].princ.size(), 1U);
  EXPECT_EQ(*p->statements[0].princ.begin(),
	    Principal::wildcard());
  EXPECT_TRUE(p->statements[0].noprinc.empty());
  EXPECT_EQ(p->statements[0].effect, Effect::Allow);
  Action_t act;
  act[s3ListBucket] = 1;
  EXPECT_EQ(p->statements[0].action, act);
  EXPECT_EQ(p->statements[0].notaction, None);
  ASSERT_FALSE(p->statements[0].resource.empty());
  ASSERT_EQ(p->statements[0].resource.size(), 2U);
  EXPECT_EQ(p->statements[0].resource.begin()->partition, Partition::aws);
  EXPECT_EQ(p->statements[0].resource.begin()->service, Service::s3);
  EXPECT_TRUE(p->statements[0].resource.begin()->region.empty());
  EXPECT_EQ(p->statements[0].resource.begin()->account, arbitrary_tenant);
  EXPECT_EQ(p->statements[0].resource.begin()->resource, "example_bucket");
  EXPECT_EQ((p->statements[0].resource.begin() + 1)->resource, "example_bucket/*");
  EXPECT_TRUE(p->statements[0].notresource.empty());
  ASSERT_FALSE(p->statements[0].conditions.empty());
  ASSERT_EQ(p->statements[0].conditions.size(), 2U);
  EXPECT_EQ(p->statements[0].conditions[0].op, TokenID::IpAddress);
  EXPECT_EQ(p->statements[0].conditions[0].key, "aws:SourceIp");
  ASSERT_FALSE(p->statements[0].conditions[0].vals.empty());
  EXPECT_EQ(p->statements[0].conditions[0].vals.size(), 2U);
  EXPECT_EQ(p->statements[0].conditions[0].vals[0], "192.168.1.0/24");
  EXPECT_EQ(p->statements[0].conditions[0].vals[1], "::1");
  boost::optional<rgw::IAM::MaskedIP> convertedIPv4 = rgw::IAM::Condition::as_network(p->statements[0].conditions[0].vals[0]);
  EXPECT_TRUE(convertedIPv4.is_initialized());
  if (convertedIPv4.is_initialized()) {
    EXPECT_EQ(*convertedIPv4, allowedIPv4Range);
  }

  EXPECT_EQ(p->statements[0].conditions[1].op, TokenID::NotIpAddress);
  EXPECT_EQ(p->statements[0].conditions[1].key, "aws:SourceIp");
  ASSERT_FALSE(p->statements[0].conditions[1].vals.empty());
  EXPECT_EQ(p->statements[0].conditions[1].vals.size(), 2U);
  EXPECT_EQ(p->statements[0].conditions[1].vals[0], "192.168.1.1/32");
  EXPECT_EQ(p->statements[0].conditions[1].vals[1], "2001:0db8:85a3:0000:0000:8a2e:0370:7334");
  boost::optional<rgw::IAM::MaskedIP> convertedIPv6 = rgw::IAM::Condition::as_network(p->statements[0].conditions[1].vals[1]);
  EXPECT_TRUE(convertedIPv6.is_initialized());
  if (convertedIPv6.is_initialized()) {
    EXPECT_EQ(*convertedIPv6, allowedIPv6);
  }
}

TEST_F(IPPolicyTest, EvalIPAddress) {
  auto allowp =
    Policy(cct.get(), &arbitrary_tenant, ip_address_allow_example, true);
  auto denyp =
    Policy(cct.get(), &arbitrary_tenant, ip_address_deny_example, true);
  auto fullp =
    Policy(cct.get(), &arbitrary_tenant, ip_address_full_example, true);
  Environment e;
  Environment allowedIP, blocklistedIP, allowedIPv6, blocklistedIPv6;
  allowedIP.emplace("aws:SourceIp","192.168.1.2");
  allowedIPv6.emplace("aws:SourceIp", "::1");
  blocklistedIP.emplace("aws:SourceIp", "192.168.1.1");
  blocklistedIPv6.emplace("aws:SourceIp", "2001:0db8:85a3:0000:0000:8a2e:0370:7334");
  boost::optional<Principal> principal;

  auto trueacct = PrincipalIdentity(
    Principal::account("ACCOUNT-ID-WITHOUT-HYPHENS"));
  // Without an IP address in the environment then evaluation will always pass
  ARN arn1(Partition::aws, Service::s3,
			    "", arbitrary_tenant, "example_bucket");
  EXPECT_EQ(allowp.eval(e, trueacct, s3ListBucket, arn1, principal),
            Effect::Pass);
  ARN arn2(Partition::aws, Service::s3,
      "", arbitrary_tenant, "example_bucket/myobject");
  EXPECT_EQ(fullp.eval(e, trueacct, s3ListBucket, arn2, principal),
            Effect::Pass);

  ARN arn3(Partition::aws, Service::s3,
			    "", arbitrary_tenant, "example_bucket");
  EXPECT_EQ(allowp.eval(allowedIP, trueacct, s3ListBucket, arn3, principal),
            Effect::Allow);
  ARN arn4(Partition::aws, Service::s3,
			    "", arbitrary_tenant, "example_bucket");
  EXPECT_EQ(allowp.eval(blocklistedIPv6, trueacct, s3ListBucket, arn4, principal),
            Effect::Pass);

  ARN arn5(Partition::aws, Service::s3,
			   "", arbitrary_tenant, "example_bucket");
  EXPECT_EQ(denyp.eval(allowedIP, trueacct, s3ListBucket, arn5, principal),
            Effect::Deny);
  ARN arn6(Partition::aws, Service::s3,
			   "", arbitrary_tenant, "example_bucket/myobject");
  EXPECT_EQ(denyp.eval(allowedIP, trueacct, s3ListBucket, arn6, principal),
            Effect::Deny);

  ARN arn7(Partition::aws, Service::s3,
			   "", arbitrary_tenant, "example_bucket");
  EXPECT_EQ(denyp.eval(blocklistedIP, trueacct, s3ListBucket, arn7, principal),
            Effect::Pass);
  ARN arn8(Partition::aws, Service::s3,
			   "", arbitrary_tenant, "example_bucket/myobject");
  EXPECT_EQ(denyp.eval(blocklistedIP, trueacct, s3ListBucket, arn8, principal),
            Effect::Pass);

  ARN arn9(Partition::aws, Service::s3,
			   "", arbitrary_tenant, "example_bucket");
  EXPECT_EQ(denyp.eval(blocklistedIPv6, trueacct, s3ListBucket, arn9, principal),
            Effect::Pass);
  ARN arn10(Partition::aws, Service::s3,
			   "", arbitrary_tenant, "example_bucket/myobject");
  EXPECT_EQ(denyp.eval(blocklistedIPv6, trueacct, s3ListBucket, arn10, principal),
	    Effect::Pass);
  ARN arn11(Partition::aws, Service::s3,
			   "", arbitrary_tenant, "example_bucket");
  EXPECT_EQ(denyp.eval(allowedIPv6, trueacct, s3ListBucket, arn11, principal),
	    Effect::Deny);
  ARN arn12(Partition::aws, Service::s3,
			   "", arbitrary_tenant, "example_bucket/myobject");
  EXPECT_EQ(denyp.eval(allowedIPv6, trueacct, s3ListBucket, arn12, principal),
	    Effect::Deny);

  ARN arn13(Partition::aws, Service::s3,
			   "", arbitrary_tenant, "example_bucket");
  EXPECT_EQ(fullp.eval(allowedIP, trueacct, s3ListBucket, arn13, principal),
	    Effect::Allow);
  ARN arn14(Partition::aws, Service::s3,
      "", arbitrary_tenant, "example_bucket/myobject");
  EXPECT_EQ(fullp.eval(allowedIP, trueacct, s3ListBucket, arn14, principal),
	    Effect::Allow);

  ARN arn15(Partition::aws, Service::s3,
			   "", arbitrary_tenant, "example_bucket");
  EXPECT_EQ(fullp.eval(blocklistedIP, trueacct, s3ListBucket, arn15, principal),
	    Effect::Pass);
  ARN arn16(Partition::aws, Service::s3,
			   "", arbitrary_tenant, "example_bucket/myobject");
  EXPECT_EQ(fullp.eval(blocklistedIP, trueacct, s3ListBucket, arn16, principal),
	    Effect::Pass);

  ARN arn17(Partition::aws, Service::s3,
			   "", arbitrary_tenant, "example_bucket");
  EXPECT_EQ(fullp.eval(allowedIPv6, trueacct, s3ListBucket, arn17, principal),
	    Effect::Allow);
  ARN arn18(Partition::aws, Service::s3,
			   "", arbitrary_tenant, "example_bucket/myobject");
  EXPECT_EQ(fullp.eval(allowedIPv6, trueacct, s3ListBucket, arn18, principal),
	    Effect::Allow);

  ARN arn19(Partition::aws, Service::s3,
			   "", arbitrary_tenant, "example_bucket");
  EXPECT_EQ(fullp.eval(blocklistedIPv6, trueacct, s3ListBucket, arn19, principal),
	    Effect::Pass);
  ARN arn20(Partition::aws, Service::s3,
			   "", arbitrary_tenant, "example_bucket/myobject");
  EXPECT_EQ(fullp.eval(blocklistedIPv6, trueacct, s3ListBucket, arn20, principal),
	    Effect::Pass);
}

string IPPolicyTest::ip_address_allow_example = R"(
{
  "Version": "2012-10-17",
  "Id": "S3SimpleIPPolicyTest",
  "Statement": [{
    "Sid": "1",
    "Effect": "Allow",
    "Principal": {"AWS": ["arn:aws:iam::ACCOUNT-ID-WITHOUT-HYPHENS:root"]},
    "Action": "s3:ListBucket",
    "Resource": [
      "arn:aws:s3:::example_bucket"
    ],
    "Condition": {
      "IpAddress": {"aws:SourceIp": "192.168.1.0/24"}
    }
  }]
}
)";

string IPPolicyTest::ip_address_deny_example = R"(
{
  "Version": "2012-10-17",
  "Id": "S3IPPolicyTest",
  "Statement": {
    "Effect": "Deny",
    "Sid": "IPDeny",
    "Action": "s3:ListBucket",
    "Principal": {"AWS": ["arn:aws:iam::ACCOUNT-ID-WITHOUT-HYPHENS:root"]},
    "Resource": [
      "arn:aws:s3:::example_bucket",
      "arn:aws:s3:::example_bucket/*"
    ],
    "Condition": {
      "NotIpAddress": {"aws:SourceIp": ["192.168.1.1/32", "2001:0db8:85a3:0000:0000:8a2e:0370:7334"]}
    }
  }
}
)";

string IPPolicyTest::ip_address_full_example = R"(
{
  "Version": "2012-10-17",
  "Id": "S3IPPolicyTest",
  "Statement": {
    "Effect": "Allow",
    "Sid": "IPAllow",
    "Action": "s3:ListBucket",
    "Principal": "*",
    "Resource": [
      "arn:aws:s3:::example_bucket",
      "arn:aws:s3:::example_bucket/*"
    ],
    "Condition": {
      "IpAddress": {"aws:SourceIp": ["192.168.1.0/24", "::1"]},
      "NotIpAddress": {"aws:SourceIp": ["192.168.1.1/32", "2001:0db8:85a3:0000:0000:8a2e:0370:7334"]}
    }
  }
}
)";

TEST(MatchWildcards, Simple)
{
  EXPECT_TRUE(match_wildcards("", ""));
  EXPECT_TRUE(match_wildcards("", "", MATCH_CASE_INSENSITIVE));
  EXPECT_FALSE(match_wildcards("", "abc"));
  EXPECT_FALSE(match_wildcards("", "abc", MATCH_CASE_INSENSITIVE));
  EXPECT_FALSE(match_wildcards("abc", ""));
  EXPECT_FALSE(match_wildcards("abc", "", MATCH_CASE_INSENSITIVE));
  EXPECT_TRUE(match_wildcards("abc", "abc"));
  EXPECT_TRUE(match_wildcards("abc", "abc", MATCH_CASE_INSENSITIVE));
  EXPECT_FALSE(match_wildcards("abc", "abC"));
  EXPECT_TRUE(match_wildcards("abc", "abC", MATCH_CASE_INSENSITIVE));
  EXPECT_FALSE(match_wildcards("abC", "abc"));
  EXPECT_TRUE(match_wildcards("abC", "abc", MATCH_CASE_INSENSITIVE));
  EXPECT_FALSE(match_wildcards("abc", "abcd"));
  EXPECT_FALSE(match_wildcards("abc", "abcd", MATCH_CASE_INSENSITIVE));
  EXPECT_FALSE(match_wildcards("abcd", "abc"));
  EXPECT_FALSE(match_wildcards("abcd", "abc", MATCH_CASE_INSENSITIVE));
}

TEST(MatchWildcards, QuestionMark)
{
  EXPECT_FALSE(match_wildcards("?", ""));
  EXPECT_FALSE(match_wildcards("?", "", MATCH_CASE_INSENSITIVE));
  EXPECT_TRUE(match_wildcards("?", "a"));
  EXPECT_TRUE(match_wildcards("?", "a", MATCH_CASE_INSENSITIVE));
  EXPECT_TRUE(match_wildcards("?bc", "abc"));
  EXPECT_TRUE(match_wildcards("?bc", "abc", MATCH_CASE_INSENSITIVE));
  EXPECT_TRUE(match_wildcards("a?c", "abc"));
  EXPECT_TRUE(match_wildcards("a?c", "abc", MATCH_CASE_INSENSITIVE));
  EXPECT_FALSE(match_wildcards("abc", "a?c"));
  EXPECT_FALSE(match_wildcards("abc", "a?c", MATCH_CASE_INSENSITIVE));
  EXPECT_FALSE(match_wildcards("a?c", "abC"));
  EXPECT_TRUE(match_wildcards("a?c", "abC", MATCH_CASE_INSENSITIVE));
  EXPECT_TRUE(match_wildcards("ab?", "abc"));
  EXPECT_TRUE(match_wildcards("ab?", "abc", MATCH_CASE_INSENSITIVE));
  EXPECT_TRUE(match_wildcards("a?c?e", "abcde"));
  EXPECT_TRUE(match_wildcards("a?c?e", "abcde", MATCH_CASE_INSENSITIVE));
  EXPECT_TRUE(match_wildcards("???", "abc"));
  EXPECT_TRUE(match_wildcards("???", "abc", MATCH_CASE_INSENSITIVE));
  EXPECT_FALSE(match_wildcards("???", "abcd"));
  EXPECT_FALSE(match_wildcards("???", "abcd", MATCH_CASE_INSENSITIVE));
}

TEST(MatchWildcards, Asterisk)
{
  EXPECT_TRUE(match_wildcards("*", ""));
  EXPECT_TRUE(match_wildcards("*", "", MATCH_CASE_INSENSITIVE));
  EXPECT_FALSE(match_wildcards("", "*"));
  EXPECT_FALSE(match_wildcards("", "*", MATCH_CASE_INSENSITIVE));
  EXPECT_FALSE(match_wildcards("*a", ""));
  EXPECT_FALSE(match_wildcards("*a", "", MATCH_CASE_INSENSITIVE));
  EXPECT_TRUE(match_wildcards("*a", "a"));
  EXPECT_TRUE(match_wildcards("*a", "a", MATCH_CASE_INSENSITIVE));
  EXPECT_TRUE(match_wildcards("a*", "a"));
  EXPECT_TRUE(match_wildcards("a*", "a", MATCH_CASE_INSENSITIVE));
  EXPECT_TRUE(match_wildcards("a*c", "ac"));
  EXPECT_TRUE(match_wildcards("a*c", "ac", MATCH_CASE_INSENSITIVE));
  EXPECT_TRUE(match_wildcards("a*c", "abbc"));
  EXPECT_TRUE(match_wildcards("a*c", "abbc", MATCH_CASE_INSENSITIVE));
  EXPECT_FALSE(match_wildcards("a*c", "abbC"));
  EXPECT_TRUE(match_wildcards("a*c", "abbC", MATCH_CASE_INSENSITIVE));
  EXPECT_TRUE(match_wildcards("a*c*e", "abBce"));
  EXPECT_TRUE(match_wildcards("a*c*e", "abBce", MATCH_CASE_INSENSITIVE));
  EXPECT_TRUE(match_wildcards("http://*.example.com",
                              "http://www.example.com"));
  EXPECT_TRUE(match_wildcards("http://*.example.com",
                              "http://www.example.com", MATCH_CASE_INSENSITIVE));
  EXPECT_FALSE(match_wildcards("http://*.example.com",
                               "http://www.Example.com"));
  EXPECT_TRUE(match_wildcards("http://*.example.com",
                              "http://www.Example.com", MATCH_CASE_INSENSITIVE));
  EXPECT_TRUE(match_wildcards("http://example.com/*",
                              "http://example.com/index.html"));
  EXPECT_TRUE(match_wildcards("http://example.com/*/*.jpg",
                              "http://example.com/fun/smiley.jpg"));
  EXPECT_TRUE(match_wildcards("a*c", "abcc"));
  EXPECT_TRUE(match_wildcards("a*c", "abcc", MATCH_CASE_INSENSITIVE));
}

TEST(MatchPolicy, Action)
{
  constexpr auto flag = MATCH_POLICY_ACTION;
  EXPECT_TRUE(match_policy("a:b:c", "a:b:c", flag));
  EXPECT_TRUE(match_policy("a:b:c", "A:B:C", flag)); // case insensitive
  EXPECT_TRUE(match_policy("a:*:e", "a:bcd:e", flag));
  EXPECT_FALSE(match_policy("a:*", "a:b:c", flag)); // cannot span segments
}

TEST(MatchPolicy, ARN)
{
  constexpr auto flag = MATCH_POLICY_ARN;
  EXPECT_TRUE(match_policy("a:b:c", "a:b:c", flag));
  EXPECT_FALSE(match_policy("a:b:c", "A:B:C", flag)); // case sensitive
  EXPECT_TRUE(match_policy("a:*:e", "a:bcd:e", flag));
  EXPECT_FALSE(match_policy("a:*", "a:b:c", flag)); // cannot span segments
}

TEST_F(PolicyTest, EvalTopicArn) {
  const std::string text = R"({
    "Version": "2012-10-17",
    "Statement": [
      {"Effect": "Allow", "Action": "sns:*", "Resource": "*"},
      {"Effect": "Deny", "Action": "sns:GetTopicAttributes",
       "Resource": "arn:aws:sns:zonegroup:account:topic"}
    ]
  })";
  // parsed as topic policies are, without a tenant
  auto p = Policy(cct.get(), nullptr, text, true);
  Environment e;
  boost::optional<Principal> principal;

  // a statement written for a topic's ARN applies to every TopicArn that
  // names the topic, whatever partition, service and region it spells
  for (const std::string topic_arn : {"arn:aws:sns:zonegroup:account:topic",
                                      "arn:aws-cn:sns:zonegroup:account:topic",
                                      "arn:aws:s3:zonegroup:account:topic",
                                      "arn:aws:sns:other:account:topic",
                                      "arn:aws:sns::account:topic",
                                      "arn:aws-us-gov:sqs:other:account:topic"}) {
    const auto arn = parse_topic_arn(topic_arn, "zonegroup");
    ASSERT_TRUE(arn) << topic_arn;
    EXPECT_EQ(make_topic_arn("zonegroup", "account", "topic"), *arn) << topic_arn;
    EXPECT_EQ(p.eval(e, none, snsGetTopicAttributes, *arn, principal),
              Effect::Deny) << topic_arn;
  }

  const auto other_topic = parse_topic_arn("arn:aws:sns:zonegroup:account:other",
                                           "zonegroup");
  ASSERT_TRUE(other_topic);
  EXPECT_EQ(p.eval(e, none, snsGetTopicAttributes, *other_topic, principal),
            Effect::Allow);
  const auto other_account = parse_topic_arn("arn:aws:sns:zonegroup:other:topic",
                                             "zonegroup");
  ASSERT_TRUE(other_account);
  EXPECT_EQ(p.eval(e, none, snsGetTopicAttributes, *other_account, principal),
            Effect::Allow);

  const auto tenant_topic = parse_topic_arn("arn:aws:sns:other::topic", "zonegroup");
  ASSERT_TRUE(tenant_topic);
  EXPECT_EQ(make_topic_arn("zonegroup", "", "topic"), *tenant_topic);

  EXPECT_FALSE(parse_topic_arn("", "zonegroup"));
  EXPECT_FALSE(parse_topic_arn("topic", "zonegroup"));
  EXPECT_FALSE(parse_topic_arn("arn:aws:sns:zonegroup:account:", "zonegroup"));
  EXPECT_FALSE(parse_topic_arn("arn:example:sns:zonegroup:account:topic", "zonegroup"));
}

TEST_F(PolicyTest, EvalResourceArns) {
  const ARN bucket(Partition::aws, Service::s3, "", "", "bucket");
  const ARN other(Partition::aws, Service::s3, "", "", "other");
  Environment e;

  const auto eval = [&] (const std::string& element, auto resource) {
    const std::string text = R"({
      "Version": "2012-10-17",
      "Statement": [{"Effect": "Allow", "Action": "s3:ListBucket", ")" +
      element + R"(": "arn:aws:s3:::bucket"}]
    })";
    const auto p = Policy(cct.get(), nullptr, text, true);
    boost::optional<Principal> principal;
    return p.eval(e, none, s3ListBucket, resource, principal);
  };
  using One = boost::optional<const ARN&>;
  using Set = std::span<const ARN>;

  // a set of one ARN, or of none, is the same as that ARN or no resource
  EXPECT_EQ(Effect::Allow, eval("Resource", One(bucket)));
  EXPECT_EQ(Effect::Allow, eval("Resource", Set(&bucket, 1)));
  EXPECT_EQ(Effect::Pass, eval("Resource", One(other)));
  EXPECT_EQ(Effect::Pass, eval("Resource", Set(&other, 1)));
  EXPECT_EQ(Effect::Pass, eval("Resource", One()));
  EXPECT_EQ(Effect::Pass, eval("Resource", Set()));

  EXPECT_EQ(Effect::Pass, eval("NotResource", One(bucket)));
  EXPECT_EQ(Effect::Pass, eval("NotResource", Set(&bucket, 1)));
  EXPECT_EQ(Effect::Allow, eval("NotResource", One(other)));
  EXPECT_EQ(Effect::Allow, eval("NotResource", Set(&other, 1)));
  EXPECT_EQ(Effect::Pass, eval("NotResource", One()));
  EXPECT_EQ(Effect::Pass, eval("NotResource", Set()));

  // Resource and NotResource match a set if they match any ARN of it
  for (const auto& arns : {std::vector<ARN>{bucket, other},
                           std::vector<ARN>{other, bucket}}) {
    EXPECT_EQ(Effect::Allow, eval("Resource", Set(arns)));
    EXPECT_EQ(Effect::Pass, eval("NotResource", Set(arns)));
  }
}

TEST_F(PolicyTest, TopicArnsOfEveryZonegroup) {
  std::optional<RGWPeriod> period{std::in_place};
  period->period_map.zonegroups.emplace("id1", RGWZoneGroup{"id1", "zonegroup1"});
  period->period_map.zonegroups.emplace("id2", RGWZoneGroup{"id2", "zonegroup2"});
  const auto zonegroups = get_zonegroup_names(period, "zonegroup2");
  EXPECT_EQ((std::vector<std::string>{"zonegroup2", "zonegroup1"}), zonegroups);
  EXPECT_EQ((std::vector<std::string>{"zonegroup2"}),
            get_zonegroup_names(std::nullopt, "zonegroup2"));

  // a topic reached in zonegroup2, created in either
  const auto arn = make_topic_arn("zonegroup2", "account", "topic");
  const auto arns = get_topic_arns(arn, zonegroups);
  ASSERT_EQ(2u, arns.size());
  EXPECT_EQ(arn, arns[0]);
  EXPECT_EQ(make_topic_arn("zonegroup1", "account", "topic"), arns[1]);
}

// an account user that every policy principal matches
class AccountIdentity : public Identity {
  const rgw_owner owner;
  const std::optional<RGWAccountInfo> account{std::in_place};
  const std::string tenant;
 public:
  explicit AccountIdentity(const rgw_owner& owner) : owner(owner) {}

  ACLOwner get_aclowner() const override { return {owner, ""}; }
  uint32_t get_perms_from_aclspec(const DoutPrefixProvider*,
                                  const aclspec_t&) const override {
    return RGW_PERM_NONE;
  }
  bool is_admin() const override { return false; }
  bool is_owner_of(const rgw_owner& o) const override { return o == owner; }
  bool is_root() const override { return false; }
  uint32_t get_perm_mask() const override { return RGW_PERM_FULL_CONTROL; }
  void to_str(std::ostream& out) const override { out << "AccountIdentity"; }
  bool is_identity(const Principal&) const override { return true; }
  uint32_t get_identity_type() const override { return TYPE_RGW; }
  std::optional<ARN> get_caller_identity() const override { return std::nullopt; }
  std::string get_acct_name() const override { return {}; }
  std::string get_subuser() const override { return {}; }
  const std::string& get_tenant() const override { return tenant; }
  const std::optional<RGWAccountInfo>& get_account() const override {
    return account;
  }
};

// evaluates policies against a topic as the topic operations do
class TopicPolicyTest : public PolicyTest {
 protected:
  const rgw_owner account = rgw_account_id{"account"};
  const rgw_owner other_account = rgw_account_id{"other"};
  RGWProcessEnv penv;
  RGWEnv rgw_env;
  req_state s{cct.get(), penv, &rgw_env, 0};

  // the topic's ARNs, as a request to a gateway in the first zonegroup has them
  static std::vector<ARN> topic_arns(const std::vector<std::string>& zonegroups) {
    return get_topic_arns(make_topic_arn(zonegroups.front(), "account", "topic"),
                          zonegroups);
  }

  static std::string topic_in(const std::string& region) {
    return "arn:aws:sns:" + region + ":account:topic";
  }

  static std::string statement(const std::string& effect,
                               const std::string& element,
                               const std::string& resource) {
    return R"({"Effect": ")" + effect + R"(", "Principal": {"AWS": "*"}, )"
        R"("Action": "sns:*", ")" + element + R"(": ")" + resource + R"("})";
  }

  Policy parse(const std::string& statements) const {
    return Policy(cct.get(), nullptr, R"({"Version": "2012-10-17", "Statement": [)" +
                  statements + "]}", true);
  }

  void set_policies(const std::string& identity, const std::string& session) {
    s.auth.identity = std::make_unique<AccountIdentity>(account);
    s.iam_identity_policies.clear();
    if (!identity.empty()) {
      s.iam_identity_policies.push_back(parse(identity));
    }
    s.session_policies.clear();
    if (!session.empty()) {
      s.session_policies.push_back(parse(session));
    }
  }

  // each argument is a policy's list of statements, or empty for no policy
  bool allowed(const std::vector<ARN>& arns, const rgw_owner& topic_owner,
               const std::string& identity, const std::string& topic,
               const std::string& session = "") {
    set_policies(identity, session);
    boost::optional<Policy> topic_policy;
    if (!topic.empty()) {
      topic_policy = parse(topic);
    }
    return verify_topic_permission(&s, &s, topic_owner, arns, topic_policy,
                                   snsGetTopicAttributes);
  }

  // the same answer is expected from an identity policy and a topic policy
  void expect_allowed(bool result, const std::vector<ARN>& arns,
                      const std::string& statements) {
    EXPECT_EQ(result, allowed(arns, account, statements, "")) << statements;
    EXPECT_EQ(result, allowed(arns, account, "", statements)) << statements;
  }

  // whether a statement with this element applies to the topic, as an Allow
  // and as a Deny
  void expect_applies(bool applies, const std::vector<ARN>& arns,
                      const std::string& element, const std::string& resource) {
    expect_allowed(applies, arns, statement("Allow", element, resource));
    expect_allowed(!applies, arns, statement("Allow", "Resource", "*") + ", " +
                   statement("Deny", element, resource));
  }
};

TEST_F(TopicPolicyTest, ResourceInEveryZonegroup) {
  for (const auto& arns : {topic_arns({"zonegroup1", "zonegroup2"}),
                           topic_arns({"zonegroup2", "zonegroup1"})}) {
    ASSERT_EQ(2u, arns.size());
    // a statement that names the topic in any zonegroup applies
    for (const std::string region : {"zonegroup1", "zonegroup2", "zonegroup*", "*"}) {
      expect_applies(true, arns, "Resource", topic_in(region));
    }
    // an ARN that no zonegroup gives the topic names nothing
    for (const std::string resource : {"arn:aws:sns:other:account:*",
                                       "arn:aws-cn:s3:*:account:*",
                                       "arn:aws:sns:zonegroup1:other:*",
                                       "arn:aws:sns:*:account:other"}) {
      expect_applies(false, arns, "Resource", resource);
    }
  }
}

TEST_F(TopicPolicyTest, NotResourceInEveryZonegroup) {
  for (const auto& arns : {topic_arns({"zonegroup1", "zonegroup2"}),
                           topic_arns({"zonegroup2", "zonegroup1"})}) {
    ASSERT_EQ(2u, arns.size());
    // a statement that excludes the topic in any zonegroup does not apply
    for (const std::string region : {"zonegroup1", "zonegroup2", "zonegroup*", "*"}) {
      expect_applies(false, arns, "NotResource", topic_in(region));
    }
    // one that excludes something else does
    for (const std::string resource : {"arn:aws:sns:other:account:*",
                                       "arn:aws-cn:s3:*:account:*",
                                       "arn:aws:sns:zonegroup1:other:*",
                                       "arn:aws:sns:*:account:other"}) {
      expect_applies(true, arns, "NotResource", resource);
    }
  }
}

TEST_F(TopicPolicyTest, OneZonegroup) {
  const auto arns = topic_arns({"zonegroup1"});
  ASSERT_EQ(1u, arns.size());
  expect_applies(true, arns, "Resource", topic_in("zonegroup1"));
  expect_applies(false, arns, "Resource", topic_in("zonegroup2"));
  expect_applies(false, arns, "NotResource", topic_in("zonegroup1"));
  expect_applies(true, arns, "NotResource", topic_in("zonegroup2"));
}

TEST_F(TopicPolicyTest, TwoPoliciesInEveryZonegroup) {
  const auto arns = topic_arns({"zonegroup1", "zonegroup2"});
  const auto allow1 = statement("Allow", "Resource", topic_in("zonegroup1"));
  const auto allow2 = statement("Allow", "Resource", topic_in("zonegroup2"));
  const auto allow_other = statement("Allow", "Resource",
                                     "arn:aws:sns:*:account:other");

  // a request from another account needs an Allow from the identity policy and
  // from the topic policy. each may name the topic in its own zonegroup
  EXPECT_TRUE(allowed(arns, other_account, allow1, allow1));
  EXPECT_TRUE(allowed(arns, other_account, allow1, allow2));
  EXPECT_TRUE(allowed(arns, other_account, allow2, allow1));
  EXPECT_FALSE(allowed(arns, other_account, allow1, ""));
  EXPECT_FALSE(allowed(arns, other_account, "", allow2));
  EXPECT_FALSE(allowed(arns, other_account, allow1, allow_other));
  EXPECT_FALSE(allowed(arns, other_account, allow_other, allow2));

  // so does a session policy, with the identity policy
  EXPECT_TRUE(allowed(arns, account, allow1, "", allow1));
  EXPECT_TRUE(allowed(arns, account, allow1, "", allow2));
  EXPECT_TRUE(allowed(arns, account, allow2, "", allow1));
  EXPECT_FALSE(allowed(arns, account, allow1, "", allow_other));
  EXPECT_FALSE(allowed(arns, account, allow_other, "", allow2));
}

TEST_F(TopicPolicyTest, NewTopicInEveryZonegroup) {
  // CreateTopic and DeleteTopic of a topic that does not exist evaluate the
  // identity policies only
  const auto arns = topic_arns({"zonegroup2", "zonegroup1"});
  const auto create = [&] (const std::string& statements) {
    set_policies(statements, "");
    return verify_user_permission(&s, &s, arns, rgw::IAM::snsCreateTopic, true);
  };
  const auto allow_all = statement("Allow", "Resource", "*") + ", ";
  for (const std::string region : {"zonegroup1", "zonegroup2"}) {
    const auto topic = topic_in(region);
    EXPECT_TRUE(create(statement("Allow", "Resource", topic))) << region;
    EXPECT_FALSE(create(allow_all + statement("Deny", "Resource", topic))) << region;
    EXPECT_FALSE(create(statement("Allow", "NotResource", topic))) << region;
    EXPECT_TRUE(create(allow_all + statement("Deny", "NotResource", topic))) << region;
  }
  EXPECT_FALSE(create(statement("Allow", "Resource", topic_in("other"))));
}

Action_t set_range_bits(std::uint64_t start, std::uint64_t end)
{
  Action_t result;
  for (uint64_t i = start; i < end; i++) {
    result.set(i);
  }
  return result;
}

TEST(set_cont_bits, iamconsts)
{
  EXPECT_EQ(s3AllValue, set_range_bits(0, s3All));
  EXPECT_EQ(s3objectlambdaAllValue, set_range_bits(s3All+1, s3objectlambdaAll));
  EXPECT_EQ(iamAllValue, set_range_bits(s3objectlambdaAll+1, iamAll));
  EXPECT_EQ(stsAllValue, set_range_bits(iamAll+1, stsAll));
  EXPECT_EQ(snsAllValue, set_range_bits(stsAll+1, snsAll));
  EXPECT_EQ(organizationsAllValue, set_range_bits(snsAll+1, organizationsAll));
  EXPECT_EQ(allValue , set_range_bits(0, allCount));
}

TEST(Condition, ArnLike)
{
  const std::string key = "aws:SourceArn";
  {
    Condition ArnLike{TokenID::ArnLike, key.data(), key.size(), false};
    ArnLike.vals.push_back("arn:aws:s3:::bucket");

    EXPECT_FALSE(ArnLike.eval({}, nullptr));
    EXPECT_TRUE(ArnLike.eval({{key, "arn:aws:s3:::bucket"}}, nullptr));
    EXPECT_FALSE(ArnLike.eval({{key, "arn:aws:s3:::BUCKET"}}, nullptr));
    EXPECT_FALSE(ArnLike.eval({{key, "arn:aws:s3:::user"}}, nullptr));
  }
  {
    Condition ArnLike{TokenID::ArnLike, key.data(), key.size(), false};
    ArnLike.vals.push_back("arn:aws:s3:::b*");

    EXPECT_FALSE(ArnLike.eval({}, nullptr));
    EXPECT_TRUE(ArnLike.eval({{key, "arn:aws:s3:::b"}}, nullptr));
    EXPECT_TRUE(ArnLike.eval({{key, "arn:aws:s3:::bucket"}}, nullptr));
    EXPECT_FALSE(ArnLike.eval({{key, "arn:aws:s3:::BUCKET"}}, nullptr));
    EXPECT_FALSE(ArnLike.eval({{key, "arn:aws:s3:::user"}}, nullptr));
  }
}


class ConditionTest : public ::testing::Test {
protected:
  intrusive_ptr<CephContext> cct;
  
  ConditionTest() {
    cct.reset(new CephContext(CEPH_ENTITY_TYPE_CLIENT), false);
  }
};

// Test cases for NotEquals condition logic fix
// These tests verify that NotEquals conditions use correct AND logic
// instead of incorrect OR logic (requiring mismatch with ALL values, not ANY)

TEST_F(ConditionTest, StringNotEqualsLogic)
{
  std::string key = "aws:UserName";

  // Test case: value matches one of multiple condition values
  // Should return false because value equals at least one condition value
  {
    Condition stringNotEquals{TokenID::StringNotEquals, key.data(), key.size(), false};
    stringNotEquals.vals.push_back("alice");
    stringNotEquals.vals.push_back("bob");
    stringNotEquals.vals.push_back("charlie");

    // Input "bob" matches second condition value, should return false
    EXPECT_FALSE(stringNotEquals.eval({{key, "bob"}}, nullptr));
    // Input "alice" matches first condition value, should return false
    EXPECT_FALSE(stringNotEquals.eval({{key, "alice"}}, nullptr));
  }

  // Test case: value doesn't match any condition values
  // Should return true because value differs from all condition values
  {
    Condition stringNotEquals{TokenID::StringNotEquals, key.data(), key.size(), false};
    stringNotEquals.vals.push_back("alice");
    stringNotEquals.vals.push_back("bob");
    stringNotEquals.vals.push_back("charlie");

    // Input "david" doesn't match any condition value, should return true
    EXPECT_TRUE(stringNotEquals.eval({{key, "david"}}, nullptr));
  }
}

TEST_F(ConditionTest, NumericNotEqualsLogic)
{
  std::string key = "aws:RequestedRegion";
  
  // Test case: value matches one of multiple condition values
  // Should return false because value equals at least one condition value
  {
    Condition numericNotEquals{TokenID::NumericNotEquals, key.data(), key.size(), false};
    numericNotEquals.vals.push_back("10");
    numericNotEquals.vals.push_back("20");
    numericNotEquals.vals.push_back("30");

    // Input "20" matches second condition value, should return false
    EXPECT_FALSE(numericNotEquals.eval({{key, "20"}}, nullptr));
    // Input "10" matches first condition value, should return false
    EXPECT_FALSE(numericNotEquals.eval({{key, "10"}}, nullptr));
  }

  // Test case: value doesn't match any condition values
  // Should return true because value differs from all condition values
  {
    Condition numericNotEquals{TokenID::NumericNotEquals, key.data(), key.size(), false};
    numericNotEquals.vals.push_back("10");
    numericNotEquals.vals.push_back("20");
    numericNotEquals.vals.push_back("30");

    // Input "40" doesn't match any condition value, should return true
    EXPECT_TRUE(numericNotEquals.eval({{key, "40"}}, nullptr));
  }
}

TEST_F(ConditionTest, DateNotEqualsLogic)
{
  std::string key = "aws:CurrentTime";

  // Test case: value matches one of multiple condition values
  // Should return false because value equals at least one condition value
  {
    Condition dateNotEquals{TokenID::DateNotEquals, key.data(), key.size(), false};
    dateNotEquals.vals.push_back("2023-01-01T00:00:00Z");
    dateNotEquals.vals.push_back("2023-06-01T00:00:00Z");
    dateNotEquals.vals.push_back("2023-12-01T00:00:00Z");

    // Input matches second condition value, should return false
    EXPECT_FALSE(dateNotEquals.eval({{key, "2023-06-01T00:00:00Z"}}, nullptr));
  }

  // Test case: value doesn't match any condition values
  // Should return true because value differs from all condition values
  {
    Condition dateNotEquals{TokenID::DateNotEquals, key.data(), key.size(), false};
    dateNotEquals.vals.push_back("2023-01-01T00:00:00Z");
    dateNotEquals.vals.push_back("2023-06-01T00:00:00Z");
    dateNotEquals.vals.push_back("2023-12-01T00:00:00Z");

    // Input doesn't match any condition value, should return true
    EXPECT_TRUE(dateNotEquals.eval({{key, "2024-01-01T00:00:00Z"}}, nullptr));
  }
}

TEST_F(ConditionTest, NotIpAddressLogic)
{
  std::string key = "aws:SourceIp";

  // Test case: value matches one of multiple condition values
  // Should return false because value equals at least one condition value
  {
    Condition notIpAddress{TokenID::NotIpAddress, key.data(), key.size(), false};
    notIpAddress.vals.push_back("192.168.1.1");
    notIpAddress.vals.push_back("10.0.0.1");
    notIpAddress.vals.push_back("172.16.0.1");

    // Input matches second condition value, should return false
    EXPECT_FALSE(notIpAddress.eval({{key, "10.0.0.1"}}, nullptr));
    // Input matches first condition value, should return false
    EXPECT_FALSE(notIpAddress.eval({{key, "192.168.1.1"}}, nullptr));
  }

  // Test case: value doesn't match any condition values
  // Should return true because value differs from all condition values
  {
    Condition notIpAddress{TokenID::NotIpAddress, key.data(), key.size(), false};
    notIpAddress.vals.push_back("192.168.1.1");
    notIpAddress.vals.push_back("10.0.0.1");
    notIpAddress.vals.push_back("172.16.0.1");

    // Input doesn't match any condition value, should return true
    EXPECT_TRUE(notIpAddress.eval({{key, "8.8.8.8"}}, nullptr));
  }
}

TEST_F(ConditionTest, ArnNotEqualsLogic)
{
  std::string key = "aws:SourceArn";

  // Test case: value matches one of multiple condition values
  // Should return false because value equals at least one condition value
  {
    Condition arnNotEquals{TokenID::ArnNotEquals, key.data(), key.size(), false};
    arnNotEquals.vals.push_back("arn:aws:s3:::bucket1");
    arnNotEquals.vals.push_back("arn:aws:s3:::bucket2");
    arnNotEquals.vals.push_back("arn:aws:s3:::bucket3");

    // Input matches second condition value, should return false
    EXPECT_FALSE(arnNotEquals.eval({{key, "arn:aws:s3:::bucket2"}}, nullptr));
  }

  // Test case: value doesn't match any condition values
  // Should return true because value differs from all condition values
  {
    Condition arnNotEquals{TokenID::ArnNotEquals, key.data(), key.size(), false};
    arnNotEquals.vals.push_back("arn:aws:s3:::bucket1");
    arnNotEquals.vals.push_back("arn:aws:s3:::bucket2");
    arnNotEquals.vals.push_back("arn:aws:s3:::bucket3");

    // Input doesn't match any condition value, should return true
    EXPECT_TRUE(arnNotEquals.eval({{key, "arn:aws:s3:::other-bucket"}},
                                  nullptr));
  }
}

TEST_F(ConditionTest, StringNotLikeLogic)
{
  std::string key = "s3:prefix";

  // Test case: value matches one of multiple condition patterns
  // Should return false because value matches at least one condition pattern
  {
    Condition stringNotLike{TokenID::StringNotLike, key.data(), key.size(), false};
    stringNotLike.vals.push_back("user/*");
    stringNotLike.vals.push_back("admin/*");
    stringNotLike.vals.push_back("temp/*");

    // Input matches second condition pattern, should return false
    EXPECT_FALSE(stringNotLike.eval({{key, "admin/config.txt"}}, nullptr));
    // Input matches first condition pattern, should return false
    EXPECT_FALSE(stringNotLike.eval({{key, "user/profile.jpg"}}, nullptr));
  }

  // Test case: value doesn't match any condition patterns
  // Should return true because value differs from all condition patterns
  {
    Condition stringNotLike{TokenID::StringNotLike, key.data(), key.size(), false};
    stringNotLike.vals.push_back("user/*");
    stringNotLike.vals.push_back("admin/*");
    stringNotLike.vals.push_back("temp/*");

    // Input doesn't match any condition pattern, should return true
    EXPECT_TRUE(stringNotLike.eval({{key, "public/document.pdf"}}, nullptr));
  }
}

TEST_F(ConditionTest, Null)
{
  const std::string key = "s3:prefix";

  {
    // "Null": {"s3:prefix": "true"}
    Condition isNull{TokenID::Null, key.data(), key.size(), false};
    isNull.vals.push_back("true");

    EXPECT_TRUE(isNull.eval({}, nullptr));
    EXPECT_FALSE(isNull.eval({{key, "admin/config.txt"}}, nullptr));
  }

  {
    // "Null": {"s3:prefix": "false"}
    Condition notNull{TokenID::Null, key.data(), key.size(), false};
    notNull.vals.push_back("false");

    EXPECT_FALSE(notNull.eval({}, nullptr));
    EXPECT_TRUE(notNull.eval({{key, "admin/config.txt"}}, nullptr));
  }
}

TEST_F(ConditionTest, KeyStoneRoleStringEquals)
{
  std::string key = "keystone:role";

  Condition cond{TokenID::StringEquals, key.data(), key.size(), false};
  cond.vals.push_back("testrole");

  // No roles
  EXPECT_FALSE(cond.eval({}, nullptr));

  // Single matching role
  EXPECT_TRUE(cond.eval({{key, "testrole"}}, nullptr));

  // Single non-matching role
  EXPECT_FALSE(cond.eval({{key, "member"}}, nullptr));

  //Multiple roles in env,one matches
  Environment multi_env;
  multi_env.emplace(key, "member");
  multi_env.emplace(key, "testrole");
  multi_env.emplace(key, "reader");
  EXPECT_TRUE(cond.eval(multi_env, nullptr));

  //Multiple roles in env, no match
  Environment no_match_env;
  no_match_env.emplace(key, "member");
  no_match_env.emplace(key, "reader");
  EXPECT_FALSE(cond.eval(no_match_env, nullptr));

  // Multiple identical roles (redundancy check)
  Environment duplicate_env;
  duplicate_env.emplace(key, "testrole");
  duplicate_env.emplace(key, "testrole");
  EXPECT_TRUE(cond.eval(duplicate_env, nullptr));
}

TEST_F(ConditionTest, KeyStoneRoleNotStringEquals)
{
  std::string key = "keystone:role";

  Condition cond{TokenID::StringNotEquals, key.data(), key.size(), false};
  cond.vals.push_back("admin");

  // No roles
  EXPECT_FALSE(cond.eval({}, nullptr));

  // Role matches
  EXPECT_FALSE(cond.eval({{key, "admin"}}, nullptr));

  // Role doesn't match
  EXPECT_TRUE(cond.eval({{key, "member"}}, nullptr));

  // Multiple roles in env, one matches -> false
  Environment multi_env;
  multi_env.emplace(key, "member");
  multi_env.emplace(key, "admin");
  EXPECT_FALSE(multi_env.count(key) == 0);
  EXPECT_FALSE(cond.eval(multi_env, nullptr));

  // Multiple roles, none match -> true
  Environment no_match_env;
  no_match_env.emplace(key, "member");
  no_match_env.emplace(key, "reader");
  EXPECT_TRUE(cond.eval(no_match_env, nullptr));
}

TEST_F(ConditionTest, KeyStoneRolePolicyParsing)
{
  string keystone_role_policy = R"(
  {
    "Version": "2012-10-17",
    "Statement": [{
      "Effect" : "Allow",
      "Principal": "*",
      "Action": "s3:GetObject",
      "Resource": [
        "arn:aws:s3:::example_bucket/*"
      ],
      "Condition": {
        "StringEquals": {
          "keystone:role": "testrole"
        }
      }
    }]
  }
  )";

  string tenant = "arbitrary_tenant";
  boost::optional<Policy> p;

  ASSERT_NO_THROW(
    p = Policy(cct.get(), &tenant, keystone_role_policy, true));
  ASSERT_TRUE(p);
  EXPECT_EQ(p->statements.size(), 1U);
  EXPECT_EQ(p->statements[0].conditions.size(), 1U);
  EXPECT_EQ(p->statements[0].conditions[0].key, "keystone:role");
  EXPECT_EQ(p->statements[0].conditions[0].vals.size(), 1U);
  EXPECT_EQ(p->statements[0].conditions[0].vals[0], "testrole");

  // Eval with matching role in environment
  Environment match_env;
  match_env.emplace("keystone:role", "testrole");
  EXPECT_TRUE(p->statements[0].conditions[0].eval(match_env, nullptr));

  // Eval with non-matching role
  Environment nomatch_env;
  nomatch_env.emplace("keystone:role", "member");
  EXPECT_FALSE(p->statements[0].conditions[0].eval(nomatch_env, nullptr));

  // Eval with multiple roles, one matching
  Environment multi_env;
  multi_env.emplace("keystone:role", "member");
  multi_env.emplace("keystone:role", "testrole");
  EXPECT_TRUE(p->statements[0].conditions[0].eval(multi_env, nullptr));
}

TEST_F(ConditionTest, KeystoneUserIdStringEquals)
{
  const std::string key = "keystone:userid";
  Condition cond{TokenID::StringEquals, key.data(), key.size(), false};
  cond.vals.push_back("user-123");

  EXPECT_FALSE(cond.eval({}, nullptr));
  EXPECT_TRUE(cond.eval({{key, "user-123"}}, nullptr));
  EXPECT_FALSE(cond.eval({{key, "user-456"}}, nullptr));
}
