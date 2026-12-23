// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.sv.automation.delegatebased

import com.digitalasset.canton.tracing.TraceContext
import io.opentelemetry.api.trace.Tracer
import org.apache.pekko.stream.Materializer
import org.lfdecentralizedtrust.splice.automation.{
  PollingParallelTaskExecutionTrigger,
  TaskOutcome,
  TaskSuccess,
  TriggerContext,
}
import org.lfdecentralizedtrust.splice.codegen.java.splice.amuletrules.OpenMiningRoundTriple
import org.lfdecentralizedtrust.splice.codegen.java.splice.dso.instruction.UpdateSvRightsOwnerInfoInstruction
import org.lfdecentralizedtrust.splice.store.AppStoreWithIngestion.SpliceLedgerConnectionPriority
import org.lfdecentralizedtrust.splice.store.MultiDomainAcsStore.ContractState
import org.lfdecentralizedtrust.splice.store.PageLimit
import org.lfdecentralizedtrust.splice.util.AssignedContract

import scala.concurrent.{ExecutionContext, Future}

import ExecuteUpdateSvRightsOwnerInfoInstructionTrigger.Task

class ExecuteUpdateSvRightsOwnerInfoInstructionTrigger(
    override protected val context: TriggerContext,
    override protected val svTaskContext: SvTaskBasedTrigger.Context,
)(implicit override val ec: ExecutionContext, mat: Materializer, tracer: Tracer)
    extends PollingParallelTaskExecutionTrigger[Task]
    with SvTaskBasedTrigger[Task] {

  private val store = svTaskContext.dsoStore

  override protected def retrieveTasks()(implicit tc: TraceContext): Future[Seq[Task]] =
    store.multiDomainAcsStore
      .listAssignedContracts(UpdateSvRightsOwnerInfoInstruction.COMPANION, PageLimit.tryCreate(100))
      .map(_.filterNot(isExpired))

  private def isExpired(task: Task): Boolean =
    !context.clock.now.toInstant.isBefore(task.payload.expiresAt)

  override protected def isStaleTask(task: Task)(implicit tc: TraceContext): Future[Boolean] =
    if (isExpired(task)) Future.successful(true)
    else
      store.multiDomainAcsStore
        .lookupContractById(UpdateSvRightsOwnerInfoInstruction.COMPANION)(task.contractId)
        .map(_.forall(_.state != ContractState.Assigned(task.domain)))

  override protected def completeTaskAsDsoDelegate(task: Task, controller: String)(implicit
      tc: TraceContext
  ): Future[TaskOutcome] =
    for {
      dsoRules <- store.getDsoRules()
      rounds <- store.getOpenMiningRoundTriple()
      cmd = dsoRules.exercise(
        _.exerciseDsoRules_ExecuteUpdateSvRightsOwnerInfoInstruction(
          task.contractId,
          new OpenMiningRoundTriple(
            rounds.oldest.contractId,
            rounds.middle.contractId,
            rounds.newest.contractId,
          ),
          controller,
        )
      )
      _ <- svTaskContext
        .connection(SpliceLedgerConnectionPriority.Low)
        .submit(Seq(store.key.svParty), Seq(store.key.dsoParty), cmd)
        .withSynchronizerId(dsoRules.domain)
        .noDedup
        .yieldUnit()
    } yield TaskSuccess(s"Updated SV rights owner ${task.payload.name}")
}

object ExecuteUpdateSvRightsOwnerInfoInstructionTrigger {
  type Task = AssignedContract[
    UpdateSvRightsOwnerInfoInstruction.ContractId,
    UpdateSvRightsOwnerInfoInstruction,
  ]
}
