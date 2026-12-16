// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package org.lfdecentralizedtrust.splice.validator.admin.http

import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.topology.PartyId
import com.digitalasset.canton.tracing.TraceContext
import io.circe.Json
import org.apache.pekko.stream.Materializer
import org.lfdecentralizedtrust.splice.auth.AuthenticationOnlyAuthExtractor.AuthenticatedRequest
import org.lfdecentralizedtrust.splice.http.v0.definitions
import org.lfdecentralizedtrust.splice.http.v0.scanproxy.ScanproxyResource
import org.lfdecentralizedtrust.splice.scan.admin.api.client.BftScanConnection
import org.scalatest.wordspec.AnyWordSpec

import scala.concurrent.{ExecutionContext, Future}

class HttpScanProxyHandlerTest extends AnyWordSpec with BaseTest {
  private val party = PartyId.tryFromProtoPrimitive("owner::dummy")

  private def lookup(owners: Vector[definitions.ContractWithState]) = {
    val scan = mock[BftScanConnection]
    when(scan.listSvRightsOwnersByParty(eqTo(party))(any[ExecutionContext], any[TraceContext]))
      .thenReturn(Future.successful(owners))
    new HttpScanProxyHandler(scan, loggerFactory)(
      ExecutionContext.global,
      mock[Materializer],
      tracer,
    ).listSvRightsOwnersByParty(ScanproxyResource.ListSvRightsOwnersByPartyResponse)(
      party.toProtoPrimitive
    )(AuthenticatedRequest("user", TraceContext.empty)).futureValue
  }

  "SV rights owner lookup" should {
    "forward matching contracts with their disclosure data" in {
      val owners = Vector(
        definitions.ContractWithState(
          contract = definitions.Contract(
            templateId = "package:Splice.Amulet.SvRightsOwner:SvRightsOwner",
            contractId = "contract-id",
            payload = Json.obj("name" -> Json.fromString("owner")),
            createdEventBlob = "blob",
            createdAt = "2026-01-01T00:00:00Z",
          ),
          domainId = Some("synchronizer"),
        )
      )
      lookup(owners) shouldBe ScanproxyResource.ListSvRightsOwnersByPartyResponse.OK(
        definitions.ListSvRightsOwnersByPartyResponse(owners)
      )
    }

    "return 404 when no contracts match" in {
      lookup(Vector.empty) shouldBe ScanproxyResource.ListSvRightsOwnersByPartyResponse.NotFound(
        definitions.ErrorResponse(s"No SvRightsOwner found for party: ${party.toProtoPrimitive}")
      )
    }
  }
}
