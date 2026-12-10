package org.sunbird.dp.rating.task

import java.io.File
import java.util
import java.util.UUID

import com.fasterxml.jackson.databind.{DeserializationFeature, ObjectReader}
import com.typesafe.config.ConfigFactory
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.java.typeutils.TypeExtractor
import org.apache.flink.api.java.utils.ParameterTool
import org.apache.flink.configuration.Configuration
import org.apache.flink.metrics.Counter
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment
import org.apache.flink.streaming.api.functions.ProcessFunction
import org.apache.flink.util.{Collector, OutputTag}
import org.sunbird.dp.core.job.FlinkKafkaConnector
import org.sunbird.dp.core.util.{FlinkUtil, JSONUtil}
import org.sunbird.dp.rating.domain.Event
import org.sunbird.dp.rating.function.RatingFunction

import scala.util.Try

class RatingTask(config: RatingConfig, kafkaConnector: FlinkKafkaConnector) {

  private val serialVersionUID = -7729362727131516112L

  def process(): Unit = {

    implicit val env: StreamExecutionEnvironment = FlinkUtil.getExecutionContext(config)
    implicit val eventTypeInfo: TypeInformation[Event] = TypeExtractor.getForClass(classOf[Event])

    val source = kafkaConnector.kafkaBytesSource(config.inputTopic)
    val ratings = env.addSource(source, config.RatingConsumer)
      .uid(config.RatingConsumer)
      .process(new RatingEnvelopeFunction(config.failedEvent), eventTypeInfo)
      .name("rating-envelope").uid("rating-envelope")

    val stream = ratings.rebalance()
      .process(new RatingFunction(config)).setParallelism(config.ratingParallelism)
      .name(config.ratingFunction).uid(config.ratingFunction)

    ratings.getSideOutput(config.failedEvent)
      .union(stream.getSideOutput(config.failedEvent))
      .addSink(kafkaConnector.kafkaEventSink[Event](config.kafkaIssueTopic))
      .name(config.issueEventSink).uid(config.issueEventSink)
      .setParallelism(config.ratingParallelism)
    env.execute(config.jobName)
  }

}

private[task] class RatingEnvelopeFunction(failedEvent: OutputTag[Event])
    extends ProcessFunction[Array[Byte], Event] {

  @transient private var reader: ObjectReader = _
  @transient private var invalidEnvelope: Counter = _

  override def open(parameters: Configuration): Unit = {
    reader = JSONUtil.mapper.readerFor(classOf[util.Map[_, _]])
      .`with`(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
    invalidEnvelope = getRuntimeContext.getMetricGroup.counter("invalid_unified_envelope")
  }

  override def processElement(
      raw: Array[Byte],
      context: ProcessFunction[Array[Byte], Event]#Context,
      out: Collector[Event]): Unit = {
    Try(reader.readValue[util.Map[String, Any]](raw)).toOption.filter(_ != null) match {
      case Some(envelope) =>
        envelope.get("eventType") match {
          case "RATING" =>
            val (payload, error) = envelope.get("data") match {
              case data: util.Map[_, _] =>
                val fields = data.asInstanceOf[util.Map[String, Any]]
                (new Event(fields), if (validPayload(fields)) None else Some("Invalid rating payload"))
              case _ =>
                (new Event(new util.HashMap[String, Any]()), Some("RATING data must be an object"))
            }
            error match {
              case Some(message) =>
                payload.markFailed(message)
                context.output(failedEvent, payload)
              case None => out.collect(payload)
            }
          case kind: String if kind.nonEmpty => ()
          case _ => invalidEnvelope.inc()
        }
      case None => invalidEnvelope.inc()
    }
  }

  private def validPayload(data: util.Map[String, Any]): Boolean = {
    val hasIdentity = List("activity_id", "activity_Type", "user_id").forall { key =>
      data.get(key) match {
        case value: String => value.nonEmpty
        case _ => false
      }
    }
    hasIdentity && validValues(data.get("updatedValues")) && (data.get("action") match {
      case "ratingAdd" => data.get("prevValues") == null
      case "ratingUpdate" => validValues(data.get("prevValues"))
      case _ => false
    })
  }

  private def validValues(value: Any): Boolean = value match {
    case map: util.Map[_, _] =>
      val values = map.asInstanceOf[util.Map[String, Any]]
      (values.get("rating"), values.get("updatedOn")) match {
        case (rating: java.lang.Number, timestamp: String)
            if rating.doubleValue() >= 1.0 && rating.doubleValue() <= 5.0 &&
              Try(UUID.fromString(timestamp).version()).toOption.contains(1) &&
              Option(values.get("review")).forall(_.isInstanceOf[String]) =>
          // The existing RatingFunction casts untyped map entries to Double.
          values.put("rating", java.lang.Double.valueOf(rating.doubleValue()))
          true
        case _ => false
      }
    case _ => false
  }
}

// $COVERAGE-OFF$ Disabling scoverage as the below code can only be invoked within flink cluster
object RatingTask {

  def main(args: Array[String]): Unit = {
    val configFilePath = Option(ParameterTool.fromArgs(args).get("config.file.path"))
    val config = configFilePath.map {
      path => ConfigFactory.parseFile(new File(path)).resolve()
    }.getOrElse(ConfigFactory.load("rating-feature.conf").withFallback(ConfigFactory.systemEnvironment()))
    val ratingConfig = new RatingConfig(config)
    val kafkaUtil = new FlinkKafkaConnector(ratingConfig)
    val task = new RatingTask(ratingConfig, kafkaUtil)
    task.process()
  }
}

