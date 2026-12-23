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
  UpdateSvRightsOwnerInfoInstruction,
}
import org.lfdecentralizedtrust.splice.codegen.java.splice.dso.svstate.{
  SvRewardState,
  SvRightsOwnerRewardState,
}
import org.lfdecentralizedtrust.splice.codegen.java.splice.dsorules.{
  DsoRules_ActionRequiringConfirmation,
  DsoRules_AddSvRightsOwner,
  DsoRules_MigrateToOnLedgerSvRightsOwners,
  DsoRules_RemoveSvRightsOwner,
  DsoRules_UpdateSvRightsOwnerInfo,
}
import org.lfdecentralizedtrust.splice.codegen.java.splice.dsorules.actionrequiringconfirmation.ARC_DsoRules
import org.lfdecentralizedtrust.splice.codegen.java.splice.dsorules.dsorules_actionrequiringconfirmation.{
  SRARC_AddSvRightsOwner,
  SRARC_MigrateToOnLedgerSvRightsOwners,
  SRARC_RemoveSvRightsOwner,
  SRARC_UpdateSvRightsOwnerInfo,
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
  ExecuteMigrateToOnLedgerSvRightsOwnersInstructionTrigger,
  ExpireAddSvRightsOwnerInstructionTrigger,
  ExpireMigrateToOnLedgerSvRightsOwnersInstructionTrigger,
  ExecuteUpdateSvRightsOwnerInfoInstructionTrigger,
  ExpireUpdateSvRightsOwnerInfoInstructionTrigger,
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
            .withPausedTrigger[ExecuteMigrateToOnLedgerSvRightsOwnersInstructionTrigger]
            .withPausedTrigger[ExpireMigrateToOnLedgerSvRightsOwnersInstructionTrigger]
            .withPausedTrigger[ExecuteUpdateSvRightsOwnerInfoInstructionTrigger]
            .withPausedTrigger[ExpireUpdateSvRightsOwnerInfoInstructionTrigger]
        )(config)
      )

  "SV rights owners can be added, updated, and removed through the SV vote-request endpoint" in {
    implicit env =>
      startAllSync(sv1ScanBackend, sv1Backend)
      val ownerName = "new-rights-owner"
      val removeOwner = new SRARC_RemoveSvRightsOwner(new DsoRules_RemoveSvRightsOwner(ownerName))
      assertThrowsAndLogsCommandFailures(
        propose(removeOwner),
        _.errorMessage should (include("HTTP 400 Bad Request") and include(
          "Removing an SV rights owner requires on-ledger SV rights owners to be enabled."
        )),
      )

      migrateToOnLedgerSvRightsOwners()
      val store = sv1Backend.appState.dsoStore
      val delegate = sv1Backend.dsoDelegateBasedAutomation
      val execute = delegate.trigger[ExecuteAddSvRightsOwnerInstructionTrigger]
      val expire = delegate.trigger[ExpireAddSvRightsOwnerInstructionTrigger]
      val executeUpdate = delegate.trigger[ExecuteUpdateSvRightsOwnerInfoInstructionTrigger]
      val expireUpdate = delegate.trigger[ExpireUpdateSvRightsOwnerInfoInstructionTrigger]
      val acs = sv1Backend.participantClient.ledger_api_extensions.acs
      val expiredOwnerName = "expired-rights-owner"
      val info = ownerInfo(12L)

      def instructions() =
        store.multiDomainAcsStore
          .listAssignedContracts(AddSvRightsOwnerInstruction.COMPANION)
          .futureValue

      def updateInstructions() =
        store.multiDomainAcsStore
          .listAssignedContracts(UpdateSvRightsOwnerInfoInstruction.COMPANION)
          .futureValue

      def owner() =
        acs
          .filterJava(SvRightsOwner.COMPANION)(dsoParty)
          .filter(_.data.name == ownerName)
          .loneElement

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
          owner().data.info shouldBe info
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

      val updatedInfo = ownerInfo(20L)
      actAndCheck(
        "Propose updating the rights owner's weight through the SV vote-request endpoint",
        propose(
          new SRARC_UpdateSvRightsOwnerInfo(
            new DsoRules_UpdateSvRightsOwnerInfo(ownerName, info, updatedInfo)
          )
        ),
      )(
        "The approved update instruction is ingested",
        _ => {
          val instruction = updateInstructions().loneElement.payload
          instruction.name shouldBe ownerName
          instruction.baseInfo shouldBe info
          instruction.newInfo shouldBe updatedInfo
        },
      )

      actAndCheck("Run the update execution trigger", runUntilTaskSucceeds(executeUpdate))(
        "The owner's weight is updated and the instruction is consumed",
        _ => {
          owner().data.info shouldBe updatedInfo
          updateInstructions() shouldBe empty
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
      val (_, updateExpiresAt) = actAndCheck(
        "Propose another update to the rights owner's weight",
        propose(
          new SRARC_UpdateSvRightsOwnerInfo(
            new DsoRules_UpdateSvRightsOwnerInfo(ownerName, updatedInfo, ownerInfo(30L))
          )
        ),
      )(
        "The second update instruction is ingested",
        _ => updateInstructions().loneElement.payload.expiresAt,
      )

      runExpectingNoTask(expire)
      runExpectingNoTask(expireUpdate)
      val lastExpiry = if (expiresAt.isAfter(updateExpiresAt)) expiresAt else updateExpiresAt
      advanceTime(
        Duration
          .between(getLedgerTime.toInstant, lastExpiry)
          .plus(sv1Backend.config.automation.clockSkewAutomationDelay.asJava)
          .plusSeconds(1)
      )
      runExpectingNoTask(execute)
      runExpectingNoTask(executeUpdate)

      actAndCheck("Run the expiry trigger", runUntilTaskSucceeds(expire))(
        "The expired instruction is archived and the owner is absent",
        _ => {
          instructions() shouldBe empty
          acs
            .filterJava(SvRightsOwner.COMPANION)(dsoParty)
            .map(_.data.name) should not contain (expiredOwnerName)
        },
      )

      actAndCheck("Run the update expiry trigger", runUntilTaskSucceeds(expireUpdate))(
        "The expired update is archived and the owner's weight is preserved",
        _ => {
          updateInstructions() shouldBe empty
          owner().data.info shouldBe updatedInfo
        },
      )

      actAndCheck(
        "Propose removing the rights owner through the SV vote-request endpoint",
        propose(removeOwner),
      )(
        "The approved removal archives the owner and its reward state",
        _ => {
          store
            .getDsoRules()
            .futureValue
            .payload
            .svRightsOwners
            .get()
            .map
            .containsKey(ownerName) shouldBe false
          acs
            .filterJava(SvRightsOwner.COMPANION)(dsoParty)
            .map(_.data.name) should contain only ("initial-rights-owner")
          acs
            .filterJava(SvRightsOwnerRewardState.COMPANION)(dsoParty)
            .filter(_.data.svRightsOwnerName == ownerName) shouldBe empty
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
    val svInfo = dsoInfo.dsoRules.payload.svs.get(dsoInfo.svParty.toProtoPrimitive)
    val ownerName = "initial-rights-owner"
    val info = ownerInfo(svInfo.svRewardWeight)
    val migration = new SRARC_MigrateToOnLedgerSvRightsOwners(
      new DsoRules_MigrateToOnLedgerSvRightsOwners(JMap.of(ownerName, info))
    )
    val store = sv1Backend.appState.dsoStore
    val delegate = sv1Backend.dsoDelegateBasedAutomation
    val execute = delegate.trigger[ExecuteMigrateToOnLedgerSvRightsOwnersInstructionTrigger]
    val expire = delegate.trigger[ExpireMigrateToOnLedgerSvRightsOwnersInstructionTrigger]
    val acs = sv1Backend.participantClient.ledger_api_extensions.acs

    def instructions() =
      store.multiDomainAcsStore
        .listAssignedContracts(MigrateToOnLedgerSvRightsOwnersInstruction.COMPANION)
        .futureValue

    val (_, expiresAt) = actAndCheck(
      "Approve migrating the original SV to on-ledger rights owners",
      propose(migration),
    )(
      "The migration instruction is ingested",
      _ => instructions().loneElement.payload.expiresAt,
    )

    runExpectingNoTask(expire)
    advanceTime(
      Duration
        .between(getLedgerTime.toInstant, expiresAt)
        .plus(sv1Backend.config.automation.clockSkewAutomationDelay.asJava)
        .plusSeconds(1)
    )
    runExpectingNoTask(execute)
    actAndCheck("Run the migration expiry trigger", runUntilTaskSucceeds(expire))(
      "The expired instruction is archived and the original reward state is retained",
      _ => {
        instructions() shouldBe empty
        sv1Backend.getDsoInfo().dsoRules.payload.svRightsOwners.isEmpty shouldBe true
        acs
          .filterJava(SvRewardState.COMPANION)(dsoParty)
          .loneElement
          .data
          .svName shouldBe svInfo.name
      },
    )

    actAndCheck("Approve the migration again", propose(migration))(
      "A new migration instruction is ingested",
      _ => instructions().loneElement.payload.svRightsOwners shouldBe JMap.of(ownerName, info),
    )
    actAndCheck("Run the migration execution trigger", runUntilTaskSucceeds(execute))(
      "The original SV reward state is replaced with an on-ledger rights owner reward state",
      _ => {
        instructions() shouldBe empty
        val rules = sv1Backend.getDsoInfo().dsoRules.payload
        rules.svRightsOwners.get().map.containsKey(ownerName) shouldBe true
        rules.svs.get(dsoInfo.svParty.toProtoPrimitive).svRewardWeight shouldBe 0L
        acs.filterJava(SvRightsOwner.COMPANION)(dsoParty).loneElement.data.info shouldBe info
        acs.filterJava(SvRewardState.COMPANION)(dsoParty) shouldBe empty
        val rewardState = acs.filterJava(SvRightsOwnerRewardState.COMPANION)(dsoParty).loneElement
        rewardState.data.svRightsOwnerName shouldBe ownerName
        rewardState.data.svNodeAssignmentId shouldBe "assignment"
      },
    )

    assertThrowsAndLogsCommandFailures(
      propose(migration),
      _.errorMessage should (include("HTTP 400 Bad Request") and include(
        "On-ledger SV rights owners are already enabled."
      )),
    )
  }
}
