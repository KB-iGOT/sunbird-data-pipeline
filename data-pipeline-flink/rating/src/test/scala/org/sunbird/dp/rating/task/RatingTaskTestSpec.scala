package org.sunbird.dp.rating.task

import java.nio.charset.StandardCharsets.UTF_8

import org.apache.flink.api.java.typeutils.TypeExtractor
import org.apache.flink.streaming.api.operators.ProcessOperator
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness
import org.apache.flink.util.OutputTag
import org.scalatest.FunSuite
import org.sunbird.dp.rating.domain.Event

import scala.collection.JavaConverters._

class RatingTaskTestSpec extends FunSuite {

  private val eventTypeInfo = TypeExtractor.getForClass(classOf[Event])
  private val failedEvent = new OutputTag[Event]("failed-rating-events", eventTypeInfo)
  private val timestamp = "b53641c0-f457-11f1-9aff-91a98fe4eacd"
  private val newTimestamp = "b53641c1-f457-11f1-9aff-91a98fe4eacd"

  private val capturedRating =
    """{"data":{"version":1,"action":"ratingAdd","activity_id":"do_11468687751575142417",
      |"activity_Type":"Course","user_id":"68829e90-2a5d-4fcb-b84a-825f89aa6655",
      |"created_Date":"b53641c0-f457-11f1-9aff-91a98fe4eacd","prevValues":null,
      |"updatedValues":{"updatedOn":"b53641c0-f457-11f1-9aff-91a98fe4eacd","rating":5.0,
      |"review":"Nice Course"}},"eventType":"RATING","version":2}""".stripMargin

  private val updatedRating = capturedRating
    .replace("ratingAdd", "ratingUpdate")
    .replace(""""prevValues":null""",
      s""""prevValues":{"updatedOn":"$timestamp","rating":5,"review":"Nice Course"}""")
    .replace(s""""updatedValues":{"updatedOn":"$timestamp","rating":5.0,""",
      s""""updatedValues":{"updatedOn":"$newTimestamp","rating":4.5,""")
    .replace(""""review":"Nice Course"}}""", """"review":null}}""")

  test("unwraps the captured rating add into the existing flat Event") {
    withHarness { harness =>
      emit(harness, capturedRating)

      val events = harness.extractOutputValues().asScala.toList
      assert(events.size == 1)
      val event = events.head
      assert(event.versionNumber == 1)
      assert(event.action == "ratingAdd")
      assert(event.activityId == "do_11468687751575142417")
      assert(event.activityType == "Course")
      assert(event.userId == "68829e90-2a5d-4fcb-b84a-825f89aa6655")
      assert(event.prevValues == null)
      assert(event.updatedValues.get("updatedOn") == timestamp)
      assert(event.updatedValues.get("rating") == java.lang.Double.valueOf(5.0))
      assert(event.updatedValues.get("review") == "Nice Course")
      assert(rejected(harness).isEmpty)
    }
  }

  test("preserves the old and new values of a rating update") {
    withHarness { harness =>
      emit(harness, updatedRating)

      val events = harness.extractOutputValues().asScala.toList
      assert(events.size == 1)
      val event = events.head
      assert(event.action == "ratingUpdate")
      assert(event.prevValues.get("updatedOn") == timestamp)
      assert(event.prevValues.get("rating").isInstanceOf[java.lang.Double])
      assert(event.prevValues.get("rating") == java.lang.Double.valueOf(5.0))
      assert(event.prevValues.get("review") == "Nice Course")
      assert(event.updatedValues.get("updatedOn") == newTimestamp)
      assert(event.updatedValues.get("rating") == java.lang.Double.valueOf(4.5))
      assert(event.updatedValues.get("review") == null)
      assert(rejected(harness).isEmpty)
    }
  }

  test("normalizes integral scores and preserves empty reviews and the exact activity type") {
    withHarness { harness =>
      emit(harness, capturedRating
        .replace(""""rating":5.0""", """"rating":5""")
        .replace("Nice Course", "")
        .replace(""""activity_Type":"Course"""", """"activity_Type":"Resource""""))

      val events = harness.extractOutputValues().asScala.toList
      assert(events.size == 1)
      val event = events.head
      assert(event.activityType == "Resource")
      assert(event.updatedValues.get("rating").isInstanceOf[java.lang.Double])
      assert(event.updatedValues.get("rating") == java.lang.Double.valueOf(5.0))
      assert(event.updatedValues.get("review") == "")
    }
  }

  test("skips non-rating events without inspecting their data") {
    withHarness { harness =>
      emit(harness, """{"eventType":"COURSE_COMPLETION"}""")
      emit(harness, capturedRating.replace(""""RATING"""", """"rating""""))
      assert(harness.extractOutputValues().isEmpty)
      assert(rejected(harness).isEmpty)
    }
  }

  test("skips unclassifiable records and continues processing subsequent events") {
    withHarness { harness =>
      Seq("{", "null", "[]", "{}", """{"eventType":42}""", capturedRating + "{}")
        .foreach(emit(harness, _))
      assert(harness.extractOutputValues().isEmpty)
      assert(rejected(harness).isEmpty)

      emit(harness, capturedRating)
      assert(harness.extractOutputValues().size() == 1)
    }
  }

  test("sends invalid rating payloads to the existing failure side output") {
    val invalidPayloads = Seq(
      """{"eventType":"RATING"}""",
      """{"eventType":"RATING","data":[]}""",
      capturedRating.replace("ratingAdd", "ratingUpdate"),
      capturedRating.replace("ratingAdd", "unknownAction"),
      capturedRating.replace(""""activity_Type":"Course"""", """"activity_Type":null"""),
      capturedRating.replace(""""updatedValues":{""", """"otherValues":{"""),
      capturedRating.replace(""""rating":5.0""", """"rating":"5.0""""),
      capturedRating.replace(""""rating":5.0""", """"rating":6"""),
      capturedRating.replace(""""rating":5.0""", """"rating":null"""),
      capturedRating.replace(""""review":"Nice Course"""", """"review":42"""),
      capturedRating.replace(timestamp, "invalid-time"),
      capturedRating.replace(timestamp, "00000000-0000-4000-8000-000000000000"),
      updatedRating.replace(""""rating":5,""", """"rating":"5",""")
    )

    withHarness { harness =>
      invalidPayloads.foreach(emit(harness, _))
      assert(harness.extractOutputValues().isEmpty)
      val failures = rejected(harness)
      assert(failures.size == invalidPayloads.size)
      assert(failures.take(2).forall(_.getTelemetry.read[String]("metadata.validation_error")
        .contains("RATING data must be an object")))
      assert(failures.drop(2).forall(_.getTelemetry.read[String]("metadata.validation_error")
        .contains("Invalid rating payload")))
    }
  }

  private type Harness = OneInputStreamOperatorTestHarness[Array[Byte], Event]

  private def withHarness(run: Harness => Unit): Unit = {
    val operator = new ProcessOperator[Array[Byte], Event](new RatingEnvelopeFunction(failedEvent))
    val harness = new OneInputStreamOperatorTestHarness[Array[Byte], Event](operator)
    harness.setup(eventTypeInfo.createSerializer(harness.getExecutionConfig))
    try {
      harness.open()
      run(harness)
    } finally {
      harness.close()
    }
  }

  private def emit(harness: Harness, json: String): Unit =
    harness.processElement(json.getBytes(UTF_8), 0L)

  private def rejected(harness: Harness): List[Event] =
    Option(harness.getSideOutput(failedEvent)).map(_.asScala.toList.map(_.getValue)).getOrElse(Nil)
}
