package org.lfdecentralizedtrust.splice.integration.tests

import com.digitalasset.canton.HasExecutionContext
import org.lfdecentralizedtrust.splice.codegen.java.splice.amulet.svrightsowner.{
  SvNodeAssignment,
  SvRightsOwner,
  SvRightsOwnerInfo,
}
import org.lfdecentralizedtrust.splice.codegen.java.splice.dso.instruction.{
  AddSvRightsOwnerInstruction,
  MigrateToOnLedgerSvRightsOwnersInstruction,
}
import org.lfdecentralizedtrust.splice.codegen.java.splice.dso.svstate.{
  SvRewardState,
  SvRightsOwnerRewardState,
}
import org.lfdecentralizedtrust.splice.codegen.java.splice.dsorules.{
  DsoRules_ActionRequiringConfirmation,
  DsoRules_AddSvRightsOwner,
  DsoRules_MigrateToOnLedgerSvRightsOwners,
}
import org.lfdecentralizedtrust.splice.codegen.java.splice.dsorules.actionrequiringconfirmation.ARC_DsoRules
import org.lfdecentralizedtrust.splice.codegen.java.splice.dsorules.dsorules_actionrequiringconfirmation.{
  SRARC_AddSvRightsOwner,
  SRARC_MigrateToOnLedgerSvRightsOwners,
}
import org.lfdecentralizedtrust.splice.config.ConfigTransforms.{
  ConfigurableApp,
  updateAutomationConfig,
}
import org.lfdecentralizedtrust.splice.integration.EnvironmentDefinition
import org.lfdecentralizedtrust.splice.integration.tests.SpliceTests.{
  IntegrationTest,
  SpliceTestConsoleEnvironment,
}
import org.lfdecentralizedtrust.splice.sv.automation.delegatebased.{
  ExecuteAddSvRightsOwnerInstructionTrigger,
  ExpireAddSvRightsOwnerInstructionTrigger,
}
import org.lfdecentralizedtrust.splice.util.{TimeTestUtil, TriggerTestUtil, WalletTestUtil}

import java.time.Duration
import java.util.{List as JList, Map as JMap}

@org.lfdecentralizedtrust.splice.util.scalatesttags.SpliceDsoGovernance_0_1_33
class AddSvRightsOwnerInstructionTimeBasedIntegrationTest()
    extends IntegrationTest
    with HasExecutionContext
    with WalletTestUtil
    with TimeTestUtil
    with TriggerTestUtil {

  override def environmentDefinition: SpliceEnvironmentDefinition =
    EnvironmentDefinition
      .simpleTopology1SvWithSimTime(this.getClass.getSimpleName)
      .withManualStart
      .addConfigTransform((_, config) =>
        updateAutomationConfig(ConfigurableApp.Sv)(
          _.withPausedTrigger[ExecuteAddSvRightsOwnerInstructionTrigger]
            .withPausedTrigger[ExpireAddSvRightsOwnerInstructionTrigger]
        )(config)
      )

  "An approved add-SV-rights-owner proposal is executed before expiry and archived after expiry" in {
    implicit env =>
      startAllSync(sv1ScanBackend, sv1Backend)
      migrateToOnLedgerSvRightsOwners()
      val store = sv1Backend.appState.dsoStore
      val delegate = sv1Backend.dsoDelegateBasedAutomation
      val execute = delegate.trigger[ExecuteAddSvRightsOwnerInstructionTrigger]
      val expire = delegate.trigger[ExpireAddSvRightsOwnerInstructionTrigger]
      val acs = sv1Backend.participantClient.ledger_api_extensions.acs
      val ownerName = "new-rights-owner"
      val expiredOwnerName = "expired-rights-owner"
      val info = ownerInfo(12L)

      def instructions() =
        store.multiDomainAcsStore
          .listAssignedContracts(AddSvRightsOwnerInstruction.COMPANION)
          .futureValue

      actAndCheck(
        "Propose adding an SV rights owner through the SV vote-request endpoint",
        propose(new SRARC_AddSvRightsOwner(new DsoRules_AddSvRightsOwner(ownerName, info))),
      )(
        "The approved instruction is ingested",
        _ => instructions().loneElement.payload.name shouldBe ownerName,
      )

      actAndCheck("Run the execution trigger", runUntilTaskSucceeds(execute))(
        "The owner and its reward state are created and the instruction is consumed",
        _ => {
          val owner = acs
            .filterJava(SvRightsOwner.COMPANION)(dsoParty)
            .filter(_.data.name == ownerName)
            .loneElement
          owner.data.info shouldBe info
          val rewardState = acs
            .filterJava(SvRightsOwnerRewardState.COMPANION)(dsoParty)
            .filter(_.data.svRightsOwnerName == ownerName)
            .loneElement
          rewardState.data.svNodeAssignmentId shouldBe "assignment"
          store
            .getDsoRules()
            .futureValue
            .payload
            .svRightsOwners
            .get()
            .map
            .containsKey(ownerName) shouldBe true
          instructions() shouldBe empty
        },
      )

      val (_, expiresAt) = actAndCheck(
        "Propose adding another SV rights owner",
        propose(new SRARC_AddSvRightsOwner(new DsoRules_AddSvRightsOwner(expiredOwnerName, info))),
      )(
        "The second instruction is ingested",
        _ => {
          val instruction = instructions().loneElement
          instruction.payload.name shouldBe expiredOwnerName
          instruction.payload.expiresAt
        },
      )
      runExpectingNoTask(expire)
      advanceTime(
        Duration
          .between(getLedgerTime.toInstant, expiresAt)
          .plus(sv1Backend.config.automation.clockSkewAutomationDelay.asJava)
          .plusSeconds(1)
      )
      runExpectingNoTask(execute)

      actAndCheck("Run the expiry trigger", runUntilTaskSucceeds(expire))(
        "The expired instruction is archived and the owner is absent",
        _ => {
          instructions() shouldBe empty
          acs
            .filterJava(SvRightsOwner.COMPANION)(dsoParty)
            .map(_.data.name) should not contain (expiredOwnerName)
        },
      )
  }

  private def propose(action: DsoRules_ActionRequiringConfirmation)(implicit
      env: SpliceTestConsoleEnvironment
  ): Unit = {
    val dsoInfo = sv1Backend.getDsoInfo()
    sv1Backend.createVoteRequest(
      dsoInfo.svParty.toProtoPrimitive,
      new ARC_DsoRules(action),
      "url",
      "Manage SV rights owners",
      dsoInfo.dsoRules.payload.config.voteRequestTimeout,
      None,
    )
  }

  private def ownerInfo(
      weight: Long
  )(implicit env: SpliceTestConsoleEnvironment): SvRightsOwnerInfo = {
    val dsoInfo = sv1Backend.getDsoInfo()
    val svParty = dsoInfo.svParty.toProtoPrimitive
    val svName = dsoInfo.dsoRules.payload.svs.get(svParty).name
    new SvRightsOwnerInfo(
      svParty,
      JMap.of("assignment", new SvNodeAssignment(svName, weight, JList.of(), JList.of(), svParty)),
    )
  }

  private def migrateToOnLedgerSvRightsOwners()(implicit
      env: SpliceTestConsoleEnvironment
  ): Unit = {
    val dsoInfo = sv1Backend.getDsoInfo()
    val svParty = dsoInfo.svParty
    val svInfo = dsoInfo.dsoRules.payload.svs.get(svParty.toProtoPrimitive)
    val participant = sv1Backend.participantClientWithAdminToken
    val (_, instruction) = actAndCheck(
      "Approve migrating the original SV to on-ledger rights owners",
      propose(
        new SRARC_MigrateToOnLedgerSvRightsOwners(
          new DsoRules_MigrateToOnLedgerSvRightsOwners(
            JMap.of("initial-rights-owner", ownerInfo(svInfo.svRewardWeight))
          )
        )
      ),
    )(
      "The migration instruction is created",
      _ =>
        participant.ledger_api_extensions.acs
          .filterJava(MigrateToOnLedgerSvRightsOwnersInstruction.COMPANION)(dsoParty)
          .loneElement,
    )
    val rewardState = participant.ledger_api_extensions.acs
      .filterJava(SvRewardState.COMPANION)(dsoParty)
      .filter(_.data.svName == svInfo.name)
      .loneElement
    val rules = sv1Backend.getDsoInfo().dsoRules
    actAndCheck(
      "Execute the migration",
      participant.ledger_api_extensions.commands.submitWithResult(
        userId = sv1Backend.config.ledgerApiUser,
        actAs = Seq(svParty),
        readAs = Seq(dsoParty),
        update =
          rules.contractId.exerciseDsoRules_ExecuteMigrateToOnLedgerSvRightsOwnersInstruction(
            instruction.id,
            JMap.of(svInfo.name, rewardState.id),
            svParty.toProtoPrimitive,
          ),
      ),
    )(
      "The SV API sees on-ledger rights owners enabled",
      _ => sv1Backend.getDsoInfo().dsoRules.payload.svRightsOwners.isPresent shouldBe true,
    )
  }
}
