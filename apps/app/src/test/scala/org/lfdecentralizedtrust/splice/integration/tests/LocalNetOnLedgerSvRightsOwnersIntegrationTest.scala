package org.lfdecentralizedtrust.splice.integration.tests

import monocle.Monocle.toAppliedFocusOps
import org.lfdecentralizedtrust.splice.integration.EnvironmentDefinition
import org.lfdecentralizedtrust.splice.integration.tests.SpliceTests.IntegrationTestWithIsolatedEnvironment

import scala.jdk.CollectionConverters.*
import scala.jdk.OptionConverters.*
import scala.sys.process.*

/** Starts the docker-compose localnet with on-ledger SV rights owners (-o). */
@org.lfdecentralizedtrust.splice.util.scalatesttags.SpliceDsoGovernance_0_1_33
class LocalNetOnLedgerSvRightsOwnersIntegrationTest extends IntegrationTestWithIsolatedEnvironment {

  override def environmentDefinition: SpliceEnvironmentDefinition =
    EnvironmentDefinition
      .fromResources(Seq("localnet-topology.conf"), this.getClass.getSimpleName)
      .updateTestingConfig(
        _.focus(_.participantsWithoutLapiVerification).replace(Set("app-provider"))
      )
      .withManualStart

  // These do nothing as the clients will not actually be connected to the compose setup.
  override protected def runTokenStandardCliSanityCheck: Boolean = false
  override lazy val resetRequiredTopologyState = false

  "localnet starts with on-ledger SV rights owners" in { implicit env =>
    try {
      val ret = Seq("build-tools/splice-localnet-compose.sh", "start", "-o").!
      if (ret != 0) {
        fail("Failed to start docker-compose SV and validator")
      }
      val dsoInfo = eventuallySucceeds()(scancl("scanClient").getDsoInfo())
      val dsoRules = dsoInfo.dsoRules.payload
      dsoRules.svRightsOwners.toScala.map(_.map.keySet.asScala.toSet) shouldBe Some(
        Set("sv-rights-owner")
      )
    } finally {
      Seq("build-tools/splice-localnet-compose.sh", "stop", "-D", "-o").!
    }
  }
}
