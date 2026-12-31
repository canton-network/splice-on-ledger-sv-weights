// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.sv.automation.singlesv

import com.daml.grpc.{GrpcException, GrpcStatus}
import com.daml.metrics.api.MetricHandle.{Gauge, LabeledMetricsFactory}
import com.daml.metrics.api.MetricQualification.Saturation
import com.daml.metrics.api.{MetricInfo, MetricName, MetricsContext}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.{AsyncOrSyncCloseable, SyncCloseable}
import com.digitalasset.canton.logging.TracedLogger
import com.digitalasset.canton.logging.pretty.{Pretty, PrettyPrinting}
import com.digitalasset.canton.topology.{PartyId, SynchronizerId}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.MonadUtil
import com.digitalasset.daml.lf.data.Ref.PackageVersion
import io.grpc.Status
import io.opentelemetry.api.trace.Tracer
import org.apache.pekko.stream.Materializer
import org.lfdecentralizedtrust.splice.automation.RoundBasedRewardTrigger.RoundBasedTask
import org.lfdecentralizedtrust.splice.automation.{
  RoundBasedRewardTrigger,
  TaskOutcome,
  TaskSuccess,
  TriggerContext,
}
import org.lfdecentralizedtrust.splice.codegen.java.da.types.Tuple2
import org.lfdecentralizedtrust.splice.codegen.java.splice.amulet.svrightsowner.{
  SvNodeAssignment,
  SvRightsOwner,
}
import org.lfdecentralizedtrust.splice.codegen.java.splice.dso.svstate.SvRightsOwnerRewardState
import org.lfdecentralizedtrust.splice.codegen.java.splice.dsorules.DsoRules
import org.lfdecentralizedtrust.splice.environment.{
  PackageIdResolver,
  SpliceLedgerConnection,
  SpliceMetrics,
}
import org.lfdecentralizedtrust.splice.store.MiningRoundsStore.OpenMiningRoundContract
import org.lfdecentralizedtrust.splice.sv.store.SvDsoStore
import org.lfdecentralizedtrust.splice.util.{AmuletConfigSchedule, AssignedContract}

import java.math.RoundingMode
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters.*
import scala.math.Ordering.Implicits.*
import scala.util.Success

class ReceiveSvRewardCouponV2Trigger(
    override protected val context: TriggerContext,
    store: SvDsoStore,
    spliceLedgerConnection: SpliceLedgerConnection,
)(implicit
    override val ec: ExecutionContext,
    mat: Materializer,
    override val tracer: Tracer,
) extends RoundBasedRewardTrigger[ReceiveSvRewardCouponV2Trigger.Task] {

  import ReceiveSvRewardCouponV2Trigger.*

  private val svParty = store.key.svParty
  private val dsoParty = store.key.dsoParty

  private val svRightsOwnersMetrics = new SvRightsOwnersMetrics(context.metricsFactory)

  // The reason for which an SV rights owner is skipped, by the name of the SV rights owner.
  private val skippedOwners = new AtomicReference(Map.empty[String, String])

  // The SV rights owners that the ledger refused to mint for, and the reason. They are due again, i.e.,
  // no longer equal to the refused one, once a newer round opens or one of the contracts changes.
  private val refusedOwners = new AtomicReference(Map.empty[DueOwner, String])

  override protected def retrieveAvailableTasksForRound()(implicit
      tc: TraceContext
  ): Future[Seq[Task]] =
    for {
      dsoRules <- store.getDsoRules()
      dueOwners <- listDueOwners(dsoRules)
      refused = refusedOwners.updateAndGet(_.filter { case (owner, _) =>
        dueOwners.contains(owner)
      })
      amuletRules <- store.getAmuletRules()
      requiredAmuletVersion = PackageVersion.assertFromString(
        AmuletConfigSchedule(amuletRules)
          .getConfigAsOf(context.clock.now)
          .packageConfig
          .amulet
      )
      checkedOwners <- MonadUtil.sequentialTraverse(dueOwners) { owner =>
        refused
          .get(owner)
          .fold(checkHosting(owner, dsoRules.domain, requiredAmuletVersion))(reason =>
            Future.successful(Some(reason))
          )
          .map(_.map(owner.name -> _).toLeft(owner))
      }
    } yield {
      val (skipped, readyOwners) = checkedOwners.partitionMap(identity)
      updateSkippedOwners(skipped.toMap, dueOwners.map(_.name).toSet)
      readyOwners
        .groupBy(_.round)
        .map { case (round, owners) => Task(dsoRules, round, owners) }
        .toSeq
        .sortBy(_.roundNumber)
    }

  /** Lists the SV rights owners assigned to this SV node that have an open round to mint for, sorted by name. */
  private def listDueOwners(dsoRules: AssignedContract[DsoRules.ContractId, DsoRules])(implicit
      tc: TraceContext
  ): Future[Seq[DueOwner]] =
    Option(dsoRules.payload.svs.get(svParty.toProtoPrimitive))
      .filter(_ => dsoRules.payload.svRightsOwners.isPresent)
      .fold(Future.successful(Seq.empty[DueOwner])) { svInfo =>
        for {
          roundTriple <- store.getOpenMiningRoundTriple()
          owners <- store.listSvRightsOwnersAssignedTo(svInfo.name)
          rewardStates <- store.listSvRightsOwnerRewardStates()
        } yield {
          val openRounds =
            roundTriple.toSeq.filter(_.payload.opensAt <= context.clock.now.toInstant)
          val latestStates = latestRewardStates(rewardStates)
          for {
            owner <- owners.sortBy(_.payload.name)
            (assignmentId, assignment) <- owner.payload.info.svNodeAssignments.asScala.toSeq
            if assignment.svNodeName == svInfo.name
            rewardState <- latestStates.get((owner.payload.name, assignmentId))
            round <- openRounds.find(_.payload.round.number > lastRoundCollected(rewardState))
            newestOpenRound <- openRounds.lastOption
          } yield DueOwner(
            owner,
            assignment,
            rewardState,
            round,
            dsoRules.contractId,
            newestOpenRound,
          )
        }
      }

  /** Returns the reason for which the coupons of the SV rights owner cannot be created, if there is any. */
  private def checkHosting(
      owner: DueOwner,
      synchronizerId: SynchronizerId,
      requiredAmuletVersion: PackageVersion,
  )(implicit tc: TraceContext): Future[Option[String]] = {
    val amuletPackageName = PackageIdResolver.Package.SpliceAmulet.packageName
    val beneficiaries = couponParties(owner.assignment)
    if (beneficiaries.isEmpty) Future.successful(None)
    else
      (for {
        // The ledger accepts any string as the party of a beneficiary.
        parties <- Future(
          (beneficiaries + owner.contract.payload.info.rightsOwnerParty).toSeq
            .map(PartyId.tryFromProtoPrimitive)
        )
        packages <- spliceLedgerConnection.getSupportedPackageVersion(
          synchronizerId,
          Seq(amuletPackageName -> parties),
          context.clock.now,
        )
      } yield {
        val version = packages
          .find(_.packageName == amuletPackageName)
          .map(amuletPackage => PackageVersion.assertFromString(amuletPackage.packageVersion))
        Option.unless(version.exists(_ >= requiredAmuletVersion))(
          s"at least one of its parties is not hosted or did not vet splice-amulet $requiredAmuletVersion (supported: $version): $parties"
        )
      }).recover {
        // must not stop the other SV rights owners
        case error if !isTransient(error) =>
          Some(s"checking its parties failed: ${error.getMessage}")
      }
  }

  /** Warns about each SV rights owner that was not skipped for the same reason before. */
  private def updateSkippedOwners(skipped: Map[String, String], dueOwners: Set[String])(implicit
      tc: TraceContext
  ): Unit = {
    // An SV rights owner that is ready again stays skipped until its rewards are minted.
    val previous = skippedOwners.getAndUpdate(_.filter { case (name, _) =>
      dueOwners.contains(name)
    } ++ skipped)
    skipped.foreach { case (name, reason) =>
      val message = s"Skipping SV rewards of SV rights owner $name: $reason"
      if (previous.get(name).contains(reason)) logger.debug(message)
      else logger.warn(message)
    }
    svRightsOwnersMetrics.skipped.updateValue(skippedOwners.get().size.toLong)
  }

  override protected def completeTask(task: Task)(implicit
      tc: TraceContext
  ): Future[TaskOutcome] =
    submitWithFallback(task.owners)(submit(task, _))(logger, ec, tc).flatMap { failures =>
      failures.foreach { case (owner, error) =>
        logger.info(s"Failed to mint for SV rights owner ${owner.name}.", error)
      }
      refusedOwners
        .getAndUpdate(_ ++ failures.collect {
          case (owner, error) if !isTransient(error) =>
            owner -> s"minting for round ${task.roundNumber} failed: ${error.getMessage}"
        })
        .discard
      val mintedOwners = task.owners.diff(failures.map(_._1))
      failures.headOption match {
        // The task is stale if its owners were refused, and retried if the error is transient.
        case Some((_, error)) if mintedOwners.isEmpty => Future.failed(error)
        case _ =>
          Future.successful(
            TaskSuccess(
              s"Received SV rewards for Round ${task.roundNumber} for SV rights owners ${mintedOwners.map(_.name).mkString(", ")}"
            )
          )
      }
    }

  private def submit(task: Task, owners: Seq[DueOwner])(implicit tc: TraceContext): Future[Unit] =
    spliceLedgerConnection
      .submit(
        actAs = Seq(svParty),
        readAs = Seq(dsoParty),
        task.dsoRules
          .exercise(
            _.exerciseDsoRules_ReceiveSvRewardCouponV2(
              svParty.toProtoPrimitive,
              task.round.contractId,
              owners
                .map(owner =>
                  owner.name -> new Tuple2(owner.contract.contractId, owner.rewardState.contractId)
                )
                .toMap
                .asJava,
            )
          ),
      )
      .noDedup
      .yieldUnit()

  override protected def isStaleTask(task: Task)(implicit tc: TraceContext): Future[Boolean] =
    store.getDsoRules().flatMap(listDueOwners(_)).map { dueOwners =>
      val refused = refusedOwners.get()
      !task.owners.forall(owner => dueOwners.contains(owner) && !refused.contains(owner))
    }

  override def closeAsync(): Seq[AsyncOrSyncCloseable] = super
    .closeAsync()
    .appended(SyncCloseable("SV rights owners metrics", svRightsOwnersMetrics.close()))
}

object ReceiveSvRewardCouponV2Trigger {

  type RewardStateContract =
    AssignedContract[SvRightsOwnerRewardState.ContractId, SvRightsOwnerRewardState]

  /** An SV rights owner together with the first open round that its rewards were not minted for yet.
    * `dsoRules` and `newestOpenRound` are only here to tell a new attempt from a refused one.
    */
  case class DueOwner(
      contract: AssignedContract[SvRightsOwner.ContractId, SvRightsOwner],
      assignment: SvNodeAssignment,
      rewardState: RewardStateContract,
      round: OpenMiningRoundContract,
      dsoRules: DsoRules.ContractId,
      newestOpenRound: OpenMiningRoundContract,
  ) {
    def name: String = contract.payload.name
  }

  case class Task(
      dsoRules: AssignedContract[DsoRules.ContractId, DsoRules],
      round: OpenMiningRoundContract,
      owners: Seq[DueOwner],
  ) extends PrettyPrinting
      with RoundBasedTask {
    import com.digitalasset.canton.participant.pretty.Implicits.prettyContractId
    import org.lfdecentralizedtrust.splice.util.PrettyInstances.*

    override def pretty: Pretty[this.type] =
      prettyOfClass(
        param("dsoRulesCid", _.dsoRules.contractId),
        param("round", _.round),
        param("owners", _.owners.map(_.name.unquoted)),
      )

    def roundNumber: Long = Long.unbox(round.payload.round.number)

    def opensAt: Instant = round.payload.opensAt

    override def scheduleAtMaxTargetTime: Instant =
      opensAt.plus(round.payload.tickDuration.microseconds, ChronoUnit.MICROS)

    def closesAt: Instant = round.payload.targetClosesAt
  }

  private def lastRoundCollected(rewardState: RewardStateContract): Long =
    rewardState.payload.state.lastRoundCollected.number.longValue()

  /** The reward states by the name of the SV rights owner and the id of the SV node assignment.
    * The ledger does not enforce that there is only one for each of them, so that the one with
    * the highest round is taken to not collect a round twice.
    */
  def latestRewardStates(
      rewardStates: Seq[RewardStateContract]
  ): Map[(String, String), RewardStateContract] =
    rewardStates.groupMapReduce(state =>
      (state.payload.svRightsOwnerName, state.payload.svNodeAssignmentId)
    )(identity)((state1, state2) =>
      if (lastRoundCollected(state1) >= lastRoundCollected(state2)) state1 else state2
    )

  /** The parties with a positive weight in `svRewardCouponWeights` in `Splice.Amulet.SvRightsOwner`. */
  def couponParties(assignment: SvNodeAssignment): Set[String] = {
    val escrowWeights = assignment.escrowBeneficiaries.asScala.toSeq
      .map(escrow => escrow.beneficiary -> escrow.rewardWeight.longValue())
    val activeRewardWeight = assignment.rewardWeight - escrowWeights.map(_._2).sum
    val beneficiaryWeights = assignment.beneficiaries.asScala.toSeq.map(info =>
      info.beneficiary -> info.rewardRatio
        .multiply(java.math.BigDecimal.valueOf(activeRewardWeight))
        .setScale(0, RoundingMode.FLOOR)
        .longValueExact()
    )
    val remainingWeight = activeRewardWeight - beneficiaryWeights.map(_._2).sum
    ((assignment.defaultBeneficiary -> remainingWeight) +: (beneficiaryWeights ++ escrowWeights)).collect {
      case (party, weight) if weight > 0 => party
    }.toSet
  }

  /** Whether the error has nothing to do with the owners, e.g., an overloaded synchronizer. */
  private def isTransient(error: Throwable): Boolean = error match {
    case GrpcException(GrpcStatus(statusCode, _), _) => transientStatusCodes.contains(statusCode)
    case _ => false
  }

  private val transientStatusCodes = Set(
    Status.Code.ABORTED,
    Status.Code.DEADLINE_EXCEEDED,
    Status.Code.RESOURCE_EXHAUSTED,
    Status.Code.UNAVAILABLE,
  )

  /** Submits all owners at once and, if that is refused, one after another, so that one of them does not cost the others their rewards.
    * Returns the owners that failed. Fails if submitting all owners at once fails with a transient error.
    */
  def submitWithFallback[T](owners: Seq[T])(
      submit: Seq[T] => Future[Unit]
  )(implicit
      logger: TracedLogger,
      ec: ExecutionContext,
      tc: TraceContext,
  ): Future[Seq[(T, Throwable)]] =
    submit(owners).map(_ => Seq.empty[(T, Throwable)]).recoverWith {
      case error if !isTransient(error) =>
        if (owners.sizeIs > 1) {
          logger.info(
            s"Failed to mint for ${owners.size} SV rights owners at once, minting for them one after another.",
            error,
          )
          MonadUtil
            .sequentialTraverse(owners)(owner =>
              submit(Seq(owner))
                .transform(result => Success(result.failed.toOption.map(owner -> _)))
            )
            .map(_.flatten)
        } else Future.successful(owners.map(_ -> error))
    }

  case class SvRightsOwnersMetrics(metricsFactory: LabeledMetricsFactory) extends AutoCloseable {

    private val name: MetricName =
      SpliceMetrics.MetricsPrefix :+ "sv_rights_owners" :+ "skipped"

    val skipped: Gauge[Long] =
      metricsFactory.gauge(
        MetricInfo(
          name,
          "The number of SV rights owners whose SV rewards this SV cannot mint",
          Saturation,
          "The number of SV rights owners assigned to this SV node that are skipped when minting SV rewards, " +
            "e.g., because one of their beneficiaries is not hosted or did not vet the required packages. " +
            "The SV app logs a warning with the reason for each of them.",
        ),
        0L,
      )(MetricsContext.Empty)

    override def close(): Unit = skipped.close()
  }
}
