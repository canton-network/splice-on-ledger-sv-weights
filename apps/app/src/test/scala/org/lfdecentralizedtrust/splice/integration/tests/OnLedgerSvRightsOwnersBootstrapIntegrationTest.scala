// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.integration.tests

import org.lfdecentralizedtrust.splice.codegen.java.splice.amulet.svrightsowner.SvRightsOwner
import org.lfdecentralizedtrust.splice.config.ConfigTransforms
import org.lfdecentralizedtrust.splice.integration.EnvironmentDefinition
import org.lfdecentralizedtrust.splice.integration.tests.SpliceTests.IntegrationTest
import org.lfdecentralizedtrust.splice.sv.config.SvOnboardingConfig

import scala.jdk.CollectionConverters.*
import scala.jdk.OptionConverters.*

@org.lfdecentralizedtrust.splice.util.scalatesttags.SpliceDsoGovernance_0_1_33
class OnLedgerSvRightsOwnersBootstrapIntegrationTest extends IntegrationTest {

  override def environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition
      .simpleTopology1Sv(this.getClass.getSimpleName)
      .addConfigTransform((_, config) => ConfigTransforms.withOnLedgerSvRightsOwners(config))

  "sv1 bootstraps the DSO with on-ledger SV rights owners" in { implicit env =>
    val dsoInfo = sv1Backend.getDsoInfo()
    val sv1Config = inside(sv1Backend.config.onboarding) {
      case Some(foundDso: SvOnboardingConfig.FoundDso) => foundDso
    }
    val sv1Name = sv1Config.name
    val dsoRules = dsoInfo.dsoRules.payload
    val acs = sv1Backend.participantClientWithAdminToken.ledger_api_extensions.acs

    dsoRules.svRightsOwners.toScala.map(_.map.keySet.asScala.toSet) shouldBe Some(Set(sv1Name))
    dsoRules.svs.get(dsoInfo.svParty.toProtoPrimitive).svRewardWeight shouldBe 0L

    inside(acs.filterJava(SvRightsOwner.COMPANION)(dsoInfo.dsoParty, _ => true)) {
      case Seq(rightsOwner) =>
        rightsOwner.data.name shouldBe sv1Name
        rightsOwner.data.info.rightsOwnerParty shouldBe dsoInfo.svParty.toProtoPrimitive
        inside(rightsOwner.data.info.svNodeAssignments.values.asScala.toSeq) {
          case Seq(assignment) =>
            assignment.svNodeName shouldBe sv1Name
            assignment.rewardWeight shouldBe sv1Config.firstSvRewardWeightBps
        }
    }
  }
}
