// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.integration.tests

import com.digitalasset.canton.logging.SuppressionRule
import com.digitalasset.canton.metrics.MetricValue
import com.digitalasset.canton.topology.PartyId
import org.lfdecentralizedtrust.splice.codegen.java.splice.amulet.SvRewardCoupon
import org.lfdecentralizedtrust.splice.codegen.java.splice.amulet.svrightsowner.{
  BeneficiaryInfo,
  SvNodeAssignment,
  SvRightsOwnerInfo,
}
import org.lfdecentralizedtrust.splice.codegen.java.splice.amuletrules.OpenMiningRoundTriple
import org.lfdecentralizedtrust.splice.codegen.java.splice.dso.instruction.AddSvRightsOwnerInstruction
import org.lfdecentralizedtrust.splice.codegen.java.splice.dsorules.DsoRules
import org.lfdecentralizedtrust.splice.config.ConfigTransforms
import org.lfdecentralizedtrust.splice.config.ConfigTransforms.{
  ConfigurableApp,
  updateAutomationConfig,
}
import org.lfdecentralizedtrust.splice.environment.SpliceMetrics.MetricsPrefix
import org.lfdecentralizedtrust.splice.integration.EnvironmentDefinition
import org.lfdecentralizedtrust.splice.integration.tests.SpliceTests.{
  IntegrationTest,
  SpliceTestConsoleEnvironment,
}
import org.lfdecentralizedtrust.splice.sv.automation.singlesv.{
  ReceiveSvRewardCouponTrigger,
  ReceiveSvRewardCouponV2Trigger,
}
import org.lfdecentralizedtrust.splice.sv.util.SvUtil
import org.lfdecentralizedtrust.splice.util.TriggerTestUtil
import org.slf4j.event.Level

import scala.jdk.CollectionConverters.*

@org.lfdecentralizedtrust.splice.util.scalatesttags.SpliceDsoGovernance_0_1_33
class SvRightsOwnersRewardCouponTimeBasedIntegrationTest
    extends IntegrationTest
    with SvTimeBasedIntegrationTestUtil
    with TriggerTestUtil {

  override def environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition
      // Single SV to allow direct ledger API submissions as the DSO
      // to add SV rights owners.
      .simpleTopology1SvWithSimTime(this.getClass.getSimpleName)
      .withoutAutomaticRewardsCollectionAndAmuletMerging
      .addConfigTransforms(
        (_, config) => ConfigTransforms.withOnLedgerSvRightsOwners(config),
        (_, config) =>
          updateAutomationConfig(ConfigurableApp.Sv)(
            _.withPausedTrigger[ReceiveSvRewardCouponTrigger]
              .withPausedTrigger[ReceiveSvRewardCouponV2Trigger]
              // disable jitter and run reward automation as soon as possible
              .copy(enableNewRewardTriggerScheduling = false)
          )(config),
      )
      .withManualStart

  private def acs(implicit env: SpliceTestConsoleEnvironment) =
    sv1Backend.participantClientWithAdminToken.ledger_api_extensions.acs

  private def commands(implicit env: SpliceTestConsoleEnvironment) =
    sv1Backend.participantClientWithAdminToken.ledger_api_extensions.commands

  private def dsoRulesCid(implicit env: SpliceTestConsoleEnvironment): DsoRules.ContractId =
    sv1Backend.getDsoInfo().dsoRules.contract.contractId

  private def addSvRightsOwner(name: String, info: SvRightsOwnerInfo)(implicit
      env: SpliceTestConsoleEnvironment
  ): Unit =
    actAndCheck(
      s"Add SV rights owner $name", {
        commands.submitJava(
          Seq(dsoParty),
          commands =
            dsoRulesCid.exerciseDsoRules_AddSvRightsOwner(name, info).commands.asScala.toSeq,
        )
        val instruction = inside(
          acs.filterJava(AddSvRightsOwnerInstruction.COMPANION)(dsoParty, _.data.name == name)
        ) { case Seq(instruction) => instruction }
        val rounds = getOpenMiningRounds()
        val svParty = sv1Backend.getDsoInfo().svParty
        commands.submitJava(
          Seq(svParty),
          readAs = Seq(dsoParty),
          commands = dsoRulesCid
            .exerciseDsoRules_ExecuteAddSvRightsOwnerInstruction(
              instruction.id,
              new OpenMiningRoundTriple(
                rounds.oldestOpen.id,
                rounds.middleOpen.id,
                rounds.latestOpen.id,
              ),
              svParty.toProtoPrimitive,
            )
            .commands
            .asScala
            .toSeq,
        )
      },
    )(
      s"SV rights owner $name is added",
      _ =>
        sv1Backend
          .getDsoInfo()
          .dsoRules
          .payload
          .svRightsOwners
          .get
          .map
          .keySet
          .asScala should contain(name),
    )

  "SV rewards are minted for all SV rights owners whose parties are hosted" in { implicit env =>
    startAllSync(sv1Backend, sv1ValidatorBackend, sv1ScanBackend)

    val svInfo = sv1Backend.getDsoInfo()
    val svParty = svInfo.svParty
    val svName = svInfo.dsoRules.payload.svs.get(svParty.toProtoPrimitive).name
    val legacyTrigger = sv1Backend.dsoAutomation.trigger[ReceiveSvRewardCouponTrigger]
    val trigger = sv1Backend.dsoAutomation.trigger[ReceiveSvRewardCouponV2Trigger]

    val healthyParty = allocateRandomSvParty("healthy")
    val healthyBeneficiary = allocateRandomSvParty("healthy-beneficiary")
    val lateParty = allocateRandomSvParty("late")
    val badParty = PartyId.tryCreate("badpartyhint", svParty.uid.namespace)
    val invalidParty = "not-a-party"

    def ownerInfo(rightsOwnerParty: PartyId, weight: Long, beneficiary: String, ratio: String) =
      new SvRightsOwnerInfo(
        rightsOwnerParty.toProtoPrimitive,
        Map(
          "assignment1" -> new SvNodeAssignment(
            svName,
            weight,
            Seq.empty.asJava,
            Seq(
              new BeneficiaryInfo(beneficiary, new java.math.BigDecimal(ratio))
            ).asJava,
            rightsOwnerParty.toProtoPrimitive,
          )
        ).asJava,
      )

    def couponWeights(round: Long): Seq[(String, String, Long)] =
      acs
        .filterJava(SvRewardCoupon.COMPANION)(dsoParty, _.data.round.number == round)
        .map(coupon =>
          (
            coupon.data.svRightsOwnerName.get,
            coupon.data.beneficiary,
            coupon.data.weight.longValue(),
          )
        )

    def skippedOwners: Long =
      sv1Backend.metrics
        .get(s"$MetricsPrefix.sv_rights_owners.skipped")
        .select[MetricValue.LongPoint]
        .value
        .value

    val lateInfo = ownerInfo(lateParty, 500L, badParty.toProtoPrimitive, "0.4")
    addSvRightsOwner(
      "healthy",
      ownerInfo(healthyParty, 1000L, healthyBeneficiary.toProtoPrimitive, "0.25"),
    )
    addSvRightsOwner("late", lateInfo)
    addSvRightsOwner("invalid", ownerInfo(healthyParty, 200L, invalidParty, "0.1"))

    advanceRoundsToNextRoundOpening

    val round = getOpenMiningRounds().middleOpen.data.round.number.longValue()
    val expectedWeights = Seq(
      (svName, svParty.toProtoPrimitive, SvUtil.DefaultSV1Weight),
      ("healthy", healthyParty.toProtoPrimitive, 750L),
      ("healthy", healthyBeneficiary.toProtoPrimitive, 250L),
    )

    clue("Coupons are only created for the SV rights owners whose parties are hosted") {
      loggerFactory.assertLogsSeq(SuppressionRule.LevelAndAbove(Level.WARN))(
        runTasksUntil(trigger)(
          couponWeights(round) should contain theSameElementsAs expectedWeights
        ),
        lines => {
          forExactly(1, lines) { line =>
            line.message should include("Skipping SV rewards of SV rights owner late")
            line.message should include(badParty.toString)
          }
          forExactly(1, lines) { line =>
            line.message should include("Skipping SV rewards of SV rights owner invalid")
            line.message should include(invalidParty)
          }
        },
      )
      skippedOwners shouldBe 2L
      runExpectingNoTask(trigger)
      runExpectingNoTask(legacyTrigger)
    }

    advanceRoundsToNextRoundOpening

    clue("Coupons of the next round are created while the SV rights owner is still skipped") {
      runTasksUntil(trigger)(
        couponWeights(round + 1) should contain theSameElementsAs expectedWeights
      )
    }

    actAndCheck(
      "The SV rights owner replaces the beneficiary that is not hosted",
      commands.submitJava(
        Seq(lateParty),
        readAs = Seq(dsoParty),
        commands = dsoRulesCid
          .exerciseDsoRules_UpdateSvRightsOwnerBeneficiaries(
            "late",
            lateInfo,
            ownerInfo(lateParty, 500L, healthyBeneficiary.toProtoPrimitive, "0.4"),
            lateParty.toProtoPrimitive,
          )
          .commands
          .asScala
          .toSeq,
      ),
    )(
      "The SV app has ingested the new beneficiaries",
      _ =>
        sv1Backend.appState.dsoStore
          .listSvRightsOwnersAssignedTo(svName)
          .futureValue
          .filter(_.payload.name == "late")
          .flatMap(_.payload.info.svNodeAssignments.values.asScala)
          .flatMap(_.beneficiaries.asScala.map(_.beneficiary)) shouldBe
          Seq(healthyBeneficiary.toProtoPrimitive),
    )

    clue("Coupons of both open rounds are created for the SV rights owner that was skipped") {
      val lateWeights = Seq(
        ("late", lateParty.toProtoPrimitive, 300L),
        ("late", healthyBeneficiary.toProtoPrimitive, 200L),
      )
      runTasksUntil(trigger)(
        forAll(Seq(round, round + 1))(
          couponWeights(_) should contain theSameElementsAs expectedWeights ++ lateWeights
        )
      )
      runExpectingNoTask(trigger)
      skippedOwners shouldBe 1L
      runExpectingNoTask(legacyTrigger)
    }
  }
}
