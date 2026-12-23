// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.sv.automation.delegatebased

import com.digitalasset.canton.tracing.TraceContext
import io.opentelemetry.api.trace.Tracer
import org.apache.pekko.stream.Materializer
import org.lfdecentralizedtrust.splice.automation.{
  MultiDomainExpiredContractTrigger,
  ScheduledTaskTrigger,
  TaskOutcome,
  TaskSuccess,
  TriggerContext,
}
import org.lfdecentralizedtrust.splice.codegen.java.splice.dso.instruction.MigrateToOnLedgerSvRightsOwnersInstruction
import org.lfdecentralizedtrust.splice.store.AppStoreWithIngestion.SpliceLedgerConnectionPriority

import scala.concurrent.{ExecutionContext, Future}

import ExpireMigrateToOnLedgerSvRightsOwnersInstructionTrigger.Task

class ExpireMigrateToOnLedgerSvRightsOwnersInstructionTrigger(
    override protected val context: TriggerContext,
    override protected val svTaskContext: SvTaskBasedTrigger.Context,
)(implicit override val ec: ExecutionContext, mat: Materializer, tracer: Tracer)
    extends MultiDomainExpiredContractTrigger.Template[
      MigrateToOnLedgerSvRightsOwnersInstruction.ContractId,
      MigrateToOnLedgerSvRightsOwnersInstruction,
    ](
      svTaskContext.dsoStore.multiDomainAcsStore,
      svTaskContext.dsoStore.listExpiredMigrateToOnLedgerSvRightsOwnersInstructions,
      MigrateToOnLedgerSvRightsOwnersInstruction.COMPANION,
    )
    with SvTaskBasedTrigger[Task] {

  private val store = svTaskContext.dsoStore

  override protected def completeTaskAsDsoDelegate(task: Task, controller: String)(implicit
      tc: TraceContext
  ): Future[TaskOutcome] =
    for {
      dsoRules <- store.getDsoRules()
      cmd = dsoRules.exercise(
        _.exerciseDsoRules_ExpireMigrateToOnLedgerSvRightsOwnersInstruction(
          task.work.contractId,
          controller,
        )
      )
      _ <- svTaskContext
        .connection(SpliceLedgerConnectionPriority.Low)
        .submit(Seq(store.key.svParty), Seq(store.key.dsoParty), cmd)
        .withSynchronizerId(dsoRules.domain)
        .noDedup
        .yieldUnit()
    } yield TaskSuccess("Expired instruction to migrate to on-ledger SV rights owners")
}

object ExpireMigrateToOnLedgerSvRightsOwnersInstructionTrigger {
  type Task =
    ScheduledTaskTrigger.ReadyTask[ExecuteMigrateToOnLedgerSvRightsOwnersInstructionTrigger.Task]
}
