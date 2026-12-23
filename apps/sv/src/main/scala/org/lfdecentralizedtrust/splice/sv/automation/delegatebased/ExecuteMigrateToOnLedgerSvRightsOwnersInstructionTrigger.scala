// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.sv.automation.delegatebased

import com.digitalasset.canton.tracing.TraceContext
import io.grpc.Status
import io.opentelemetry.api.trace.Tracer
import org.apache.pekko.stream.Materializer
import org.lfdecentralizedtrust.splice.automation.{
  PollingParallelTaskExecutionTrigger,
  TaskOutcome,
  TaskStale,
  TaskSuccess,
  TriggerContext,
}
import org.lfdecentralizedtrust.splice.codegen.java.splice.dso.instruction.MigrateToOnLedgerSvRightsOwnersInstruction
import org.lfdecentralizedtrust.splice.store.AppStoreWithIngestion.SpliceLedgerConnectionPriority
import org.lfdecentralizedtrust.splice.store.MultiDomainAcsStore.ContractState
import org.lfdecentralizedtrust.splice.store.PageLimit
import org.lfdecentralizedtrust.splice.util.AssignedContract

import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters.*

import ExecuteMigrateToOnLedgerSvRightsOwnersInstructionTrigger.Task

class ExecuteMigrateToOnLedgerSvRightsOwnersInstructionTrigger(
    override protected val context: TriggerContext,
    override protected val svTaskContext: SvTaskBasedTrigger.Context,
)(implicit override val ec: ExecutionContext, mat: Materializer, tracer: Tracer)
    extends PollingParallelTaskExecutionTrigger[Task]
    with SvTaskBasedTrigger[Task] {

  private val store = svTaskContext.dsoStore

  override protected def retrieveTasks()(implicit tc: TraceContext): Future[Seq[Task]] =
    store.multiDomainAcsStore
      .listAssignedContracts(
        MigrateToOnLedgerSvRightsOwnersInstruction.COMPANION,
        PageLimit.tryCreate(100),
      )
      .map(_.filterNot(isExpired))

  private def isExpired(task: Task): Boolean =
    !context.clock.now.toInstant.isBefore(task.payload.expiresAt)

  override protected def isStaleTask(task: Task)(implicit tc: TraceContext): Future[Boolean] =
    if (isExpired(task)) Future.successful(true)
    else
      store.multiDomainAcsStore
        .lookupContractById(MigrateToOnLedgerSvRightsOwnersInstruction.COMPANION)(task.contractId)
        .map(_.forall(_.state != ContractState.Assigned(task.domain)))

  override protected def completeTaskAsDsoDelegate(task: Task, controller: String)(implicit
      tc: TraceContext
  ): Future[TaskOutcome] =
    for {
      dsoRules <- store.getDsoRules()
      outcome <-
        if (dsoRules.payload.svRightsOwners.isPresent) Future.successful(TaskStale)
        else {
          val operatorNames = dsoRules.payload.svs.values.asScala.iterator.map(_.name).toSet
          for {
            rewardStates <- Future.traverse(operatorNames.toList) { name =>
              // Wait for the merge trigger to consolidate any legacy duplicates before migrating.
              store.listSvRewardStates(name, PageLimit.tryCreate(2)).flatMap {
                case Seq(state) => Future.successful(name -> state.contractId)
                case _ =>
                  Future.failed(
                    Status.FAILED_PRECONDITION
                      .withDescription(
                        s"Migration requires exactly one SV reward state for operator $name"
                      )
                      .asRuntimeException()
                  )
              }
            }
            cmd = dsoRules.exercise(
              _.exerciseDsoRules_ExecuteMigrateToOnLedgerSvRightsOwnersInstruction(
                task.contractId,
                rewardStates.toMap.asJava,
                controller,
              )
            )
            _ <- svTaskContext
              .connection(SpliceLedgerConnectionPriority.Low)
              .submit(Seq(store.key.svParty), Seq(store.key.dsoParty), cmd)
              .withSynchronizerId(dsoRules.domain)
              .noDedup
              .yieldUnit()
          } yield TaskSuccess("Migrated to on-ledger SV rights owners")
        }
    } yield outcome
}

object ExecuteMigrateToOnLedgerSvRightsOwnersInstructionTrigger {
  type Task = AssignedContract[
    MigrateToOnLedgerSvRightsOwnersInstruction.ContractId,
    MigrateToOnLedgerSvRightsOwnersInstruction,
  ]
}
