// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.sv.automation.singlesv

import com.digitalasset.canton.topology.PartyId
import io.grpc.Status
import org.lfdecentralizedtrust.splice.codegen.java.splice.amulet.svrightsowner.{
  BeneficiaryInfo,
  EscrowBeneficiary,
  SvNodeAssignment,
}
import org.lfdecentralizedtrust.splice.codegen.java.splice.dso.svstate.{
  RewardState,
  SvRightsOwnerRewardState,
}
import org.lfdecentralizedtrust.splice.codegen.java.splice.types.Round
import org.lfdecentralizedtrust.splice.store.StoreTestBase
import org.lfdecentralizedtrust.splice.util.AssignedContract

import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.Future
import scala.jdk.CollectionConverters.*

class ReceiveSvRewardCouponV2TriggerTest extends StoreTestBase {

  private def rewardState(svRightsOwnerName: String, svNodeAssignmentId: String, lastRound: Long) =
    AssignedContract(
      contract(
        SvRightsOwnerRewardState.TEMPLATE_ID_WITH_PACKAGE_ID,
        new SvRightsOwnerRewardState.ContractId(nextCid()),
        new SvRightsOwnerRewardState(
          dsoParty.toProtoPrimitive,
          svRightsOwnerName,
          svNodeAssignmentId,
          new RewardState(0L, 0L, new Round(lastRound), 0L),
        ),
      ),
      dummyDomain,
    )

  "couponParties" should {
    val default = userParty(1)
    val beneficiary1 = userParty(2)
    val beneficiary2 = userParty(3)
    val escrow = userParty(4)

    def couponParties(
        rewardWeight: Long,
        beneficiaries: Seq[(PartyId, String)],
        escrowBeneficiaries: Seq[(PartyId, Long)] = Seq.empty,
    ): Set[PartyId] = ReceiveSvRewardCouponV2Trigger
      .couponParties(
        new SvNodeAssignment(
          "sv1",
          rewardWeight,
          escrowBeneficiaries.map { case (party, weight) =>
            new EscrowBeneficiary(party.toProtoPrimitive, weight)
          }.asJava,
          beneficiaries.map { case (party, ratio) =>
            new BeneficiaryInfo(party.toProtoPrimitive, new java.math.BigDecimal(ratio))
          }.asJava,
          default.toProtoPrimitive,
        )
      )
      .map(PartyId.tryFromProtoPrimitive)

    "contain exactly the parties with a positive weight" in {
      couponParties(100, Seq(beneficiary1 -> "0.5", beneficiary2 -> "0.5")) shouldBe
        Set(beneficiary1, beneficiary2)
      // rounded down to 33 and 66, so 1 remains for the default beneficiary
      couponParties(
        100,
        Seq(beneficiary1 -> "0.3333333333", beneficiary2 -> "0.6666666667"),
      ) shouldBe Set(default, beneficiary1, beneficiary2)
      // the share of beneficiary2 is rounded down to 0
      couponParties(100, Seq(beneficiary1 -> "0.5", beneficiary2 -> "0.0099999999")) shouldBe
        Set(default, beneficiary1)
      couponParties(100, Seq(beneficiary1 -> "1.0"), Seq(escrow -> 100L)) shouldBe Set(escrow)
      couponParties(0, Seq(beneficiary1 -> "0.5")) shouldBe Set.empty
    }
  }

  "latestRewardStates" should {
    "take the reward state with the highest round if there are duplicates" in {
      val duplicates = Seq(3L, 5L, 4L).map(rewardState("owner1", "assignment1", _))
      val otherAssignment = rewardState("owner1", "assignment2", 1L)
      val otherOwner = rewardState("owner2", "assignment1", 9L)
      ReceiveSvRewardCouponV2Trigger.latestRewardStates(
        duplicates ++ Seq(otherAssignment, otherOwner)
      ) shouldBe Map(
        ("owner1", "assignment1") -> duplicates(1),
        ("owner1", "assignment2") -> otherAssignment,
        ("owner2", "assignment1") -> otherOwner,
      )
    }
  }

  "submitWithFallback" should {
    val error = new RuntimeException("owner2 failed")
    val batchError = new RuntimeException("batch failed")

    "submit the owners one after another if the batch fails" in {
      val submitted = new AtomicReference(Seq.empty[Seq[String]])
      ReceiveSvRewardCouponV2Trigger
        .submitWithFallback(Seq("owner1", "owner2", "owner3")) { owners =>
          submitted.updateAndGet(_ :+ owners)
          if (owners.sizeIs > 1) Future.failed(batchError)
          else if (owners.contains("owner2")) Future.failed(error)
          else Future.unit
        }(logger, implicitly, implicitly)
        .map { failed =>
          submitted.get() shouldBe Seq(
            Seq("owner1", "owner2", "owner3"),
            Seq("owner1"),
            Seq("owner2"),
            Seq("owner3"),
          )
          failed shouldBe Seq("owner2" -> error)
        }
    }

    "not submit the owners one after another if the batch fails with a transient error" in {
      val submitted = new AtomicReference(Seq.empty[Seq[String]])
      val transientError = Status.UNAVAILABLE.asRuntimeException()
      ReceiveSvRewardCouponV2Trigger
        .submitWithFallback(Seq("owner1", "owner2")) { owners =>
          submitted.updateAndGet(_ :+ owners)
          Future.failed(transientError)
        }(logger, implicitly, implicitly)
        .failed
        .map { error =>
          error shouldBe transientError
          submitted.get() shouldBe Seq(Seq("owner1", "owner2"))
        }
    }

    "return all owners if none of them succeeds" in {
      ReceiveSvRewardCouponV2Trigger
        .submitWithFallback(Seq("owner1", "owner2")) { owners =>
          Future.failed(if (owners.sizeIs > 1) batchError else error)
        }(logger, implicitly, implicitly)
        .map(_ shouldBe Seq("owner1" -> error, "owner2" -> error))
    }
  }
}
