package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.common.objects.ObjectId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID

class ObjectClaimsSuite extends AnyFunSuite with Matchers:

  private val obj = ObjectId(UUID(0, 1))
  private val other = ObjectId(UUID(0, 2))

  test("a held object cannot be claimed until it is released"):
    val claims = ObjectClaims()
    val held = claims.tryClaim(obj).get
    claims.tryClaim(obj) shouldBe None
    held.release()
    claims.tryClaim(obj) should not be None

  test("waiting claims are granted one at a time, in the order asked"):
    val claims = ObjectClaims()
    val held = claims.tryClaim(obj).get
    val first = claims.claim(obj)
    val second = claims.claim(obj)
    first.isCompleted shouldBe false
    held.release()
    first.isCompleted shouldBe true
    second.isCompleted shouldBe false
    claims.tryClaim(obj) shouldBe None
    first.value.get.get.release()
    second.isCompleted shouldBe true
    claims.tryClaim(obj) shouldBe None
    second.value.get.get.release()
    claims.tryClaim(obj) should not be None

  test("a claim on a free object is given at once"):
    val claims = ObjectClaims()
    claims.claim(obj).isCompleted shouldBe true
    claims.tryClaim(obj) shouldBe None

  test("objects are claimed independently"):
    val claims = ObjectClaims()
    claims.tryClaim(obj).get
    claims.claim(obj).isCompleted shouldBe false
    claims.claim(other).isCompleted shouldBe true

  test("releasing a claim twice frees it once"):
    val claims = ObjectClaims()
    val held = claims.tryClaim(obj).get
    val first = claims.claim(obj)
    val second = claims.claim(obj)
    held.release()
    held.release()
    first.isCompleted shouldBe true
    second.isCompleted shouldBe false
