package org.sunbird.content.actors

import akka.pattern.Patterns
import com.datastax.driver.core.querybuilder.QueryBuilder
import org.apache.commons.collections4.{CollectionUtils, MapUtils}
import org.apache.commons.lang3.StringUtils
import org.slf4j.{Logger, LoggerFactory}
import org.sunbird.actor.core.BaseActor
import org.sunbird.cache.impl.RedisCache
import org.sunbird.cassandra.CassandraConnector
import org.sunbird.cloudstore.StorageService
import org.sunbird.common.dto.{Request, Response, ResponseHandler}
import org.sunbird.common.exception.{ClientException, ResponseCode}
import org.sunbird.common.{ContentParams, JsonUtils, Platform}
import org.sunbird.content.util.ExtendedRetireManager.RichListenableFuture
import org.sunbird.content.util._
import org.sunbird.graph.OntologyEngineContext
import org.sunbird.graph.dac.model.Node
import org.sunbird.graph.external.store.ExternalStore
import org.sunbird.graph.nodes.DataNode
import org.sunbird.graph.utils.NodeUtil
import org.sunbird.managers.HierarchyManager
import org.sunbird.managers.HierarchyManager.hierarchyPrefix
import org.sunbird.util.{HttpUtil, RequestUtil}

import java.time.format.DateTimeFormatter
import java.time.temporal.ChronoUnit
import java.time.{LocalDate => JLocalDate}
import java.time.{LocalDate, ZoneId, ZoneOffset, ZonedDateTime}
import java.util
import javax.inject.Inject
import scala.collection.JavaConverters._
import scala.collection.{JavaConverters, Map}
import scala.concurrent.{ExecutionContext, Future}
import scala.util.Try
import com.datastax.driver.core.{LocalDate => CassandraLocalDate}
import java.time.{LocalDate, ZonedDateTime}

class ExtendedContentActor @Inject() (implicit oec: OntologyEngineContext, ss: StorageService) extends BaseActor {

  implicit val ec: ExecutionContext = getContext().dispatcher
  private val logger: Logger = LoggerFactory.getLogger("ExtendedContentActor")
  val excludedCategories: Set[String] = Set(ContentConstants.LEARNING_RESOURCE)
  private val retirementRequestKeyspace: String =
    Platform.getString(ContentConstants.SUNBIRD_COURSE_KEYSPACE, "sunbird_courses")

  private val retirementRequestTable: String =
    Platform.getString(ContentConstants.CONTENT_RETIREMENT_RQST_TABLE, "content_retirement_requests")

  private val retirementRequestStore =
    new ExternalStore(
      retirementRequestKeyspace,
      retirementRequestTable,
      util.Arrays.asList(ContentConstants.RETITEMENT_PRIMARY_KEY)
    )
  private val copyFields: Set[String] =
    Platform.config.getStringList(ContentConstants.CONTENT_COPY_FIELDS).asScala.toSet

  // Configuration for extended read operations
  private val extendedContentReadCacheTTL: Int = Platform.getInteger(ContentConstants.EXTENDED_CONTENT_READ_CACHE_TTL, 86400)
  private val bpBatchStatsCacheIndex: Int = Platform.getInteger(ContentConstants.BP_BATCH_STATS_CACHE_INDEX, 2)
  private val bpBatchStatsPipelineChunkSize: Int = Platform.getInteger(ContentConstants.BP_BATCH_STATS_PIPELINE_CHUNK_SIZE, 50)
  private val contentEnrichmentFields: util.List[String] = Platform.config.getStringList(ContentConstants.EXTENDED_CONTENT_ENRICHMENT_FIELDS).asScala.toList.asJava
  private val childrenContentEnrichmentFields: util.List[String] = Platform.config.getStringList(ContentConstants.EXTENDED_CHILDREN_CONTENT_ENRICHMENT_FIELDS).asScala.toList.asJava
  private val contentHierarchyFields: Set[String] = Platform.config.getStringList(ContentConstants.EXTENDED_CONTENT_HIERARCHY_CHILDREN_FIELDS).asScala.toSet
  private val enrichChildrenCategories: Set[String] = Platform.config.getStringList(ContentConstants.EXTENDED_CONTENT_ENRICH_CHILDREN_CATEGORIES).asScala.toSet
  private val assessmentReadFields: util.List[String] = Platform.config.getStringList(ContentConstants.EXTENDED_CONTENT_ASSESSMENT_READ_FIELDS).asScala.toList.asJava
  private val durationSyncAllowedCategories: Set[String] = Platform.getStringList(ContentConstants.DURATION_SYNC_ALLOWED_PRIMARY_CATEGORIES, util.Arrays.asList("Course")).asScala.toSet

  override def onReceive(request: Request): Future[Response] = {
    request.getOperation match {
      case "extendedReadContent" => extendedRead(request)
      case "createVersionContent" => createNewVersionOfContent(request)
      case "scheduleRetirement" => scheduleRetirement(request)
      case "isRetirementScheduled" => isRetirementScheduled(request)
      case "decideRetirementRequest" => decideRetirementRequest(request)
      case "getRetirementStatus" => getRetirementStatus(request)
      case "syncDuration" => syncDuration(request)
      case "replaceVideo" => replaceVideo(request)
      case _ => ERROR(request.getOperation)
    }
  }

  def scheduleRetirement(request: Request): Future[Response] = {
    ExtendedRetireManager.scheduleRetirement(request)
  }

  def createNewVersionOfContent(request: Request)(implicit oec: OntologyEngineContext, ec: ExecutionContext): Future[Response] = {
    val sourceCollectionId = request.getRequest.get(ContentConstants.SOURCE_COLLECTION_ID).asInstanceOf[String]
    val createdBy = request.getRequest.get(ContentConstants.CREATED_BY).asInstanceOf[String]
    val creator = request.getRequest.get(ContentConstants.CREATOR).asInstanceOf[String]
    val createdFor = request.getRequest.get(ContentConstants.CREATED_FOR).asInstanceOf[java.util.List[String]]
    val organisation = request.getRequest.get(ContentConstants.ORGANISATION).asInstanceOf[java.util.List[String]]
    val creatorContacts = request.getRequest.get(ContentConstants.CREATOR_CONTACTS).asInstanceOf[java.util.List[java.util.Map[String, AnyRef]]]
    val channel = request.getRequest.get(ContentConstants.CHANNEL).asInstanceOf[String]
    if (StringUtils.isBlank(sourceCollectionId))
      throw new ClientException("ERR_INVALID_REQUEST", "sourceCollectionId is required")

    val readReq = new Request()
    readReq.setContext(new java.util.HashMap[String, AnyRef]() {
      {
        put("graph_id", "domain")
        put("version", ContentConstants.SCHEMA_VERSION)
        put("objectType", ContentConstants.CONTENT_OBJECT_TYPE)
        put("schemaName", ContentConstants.CONTENT_SCHEMA_NAME)
      }
    })
    readReq.put(ContentConstants.IDENTIFIER, sourceCollectionId)
    readReq.put(ContentConstants.MODE, "read")
    DataNode.read(readReq).flatMap { oldNode =>
      val oldMeta = oldNode.getMetadata
      val status = oldMeta.getOrDefault(ContentConstants.STATUS, "").asInstanceOf[String]
      val name = oldMeta.getOrDefault(ContentConstants.NAME, "").asInstanceOf[String]
      val newName: String =
        Option(request.getRequest.get(ContentConstants.NAME))
          .map(_.toString.trim)
          .filter(_.nonEmpty)
          .getOrElse(name)
      val sourceLangList = oldMeta.getOrDefault(ContentConstants.LANGUAGE, new util.ArrayList[String]()).asInstanceOf[java.util.List[String]]
      val baseLang = if (CollectionUtils.isNotEmpty(sourceLangList)) sourceLangList.get(0).toLowerCase else throw new ClientException("ERR_MISSING_LANGUAGE", "Source content must have one language")
      val contentType = oldMeta.getOrDefault(ContentConstants.CONTENT_TYPE, "").asInstanceOf[String]
      val primaryCategory = oldMeta.getOrDefault(ContentConstants.PRIMARY_CATEGORY, "").asInstanceOf[String]
      val mimeType = oldMeta.getOrDefault(ContentConstants.MIME_TYPE, "").asInstanceOf[String]
      val posterImage = oldMeta.getOrDefault(ContentConstants.POSTER_IMAGE, "").asInstanceOf[String]
      val appIcon = oldMeta.getOrDefault(ContentConstants.APP_ICON, "").asInstanceOf[String]
      val creatorLogo = oldMeta.getOrDefault(ContentConstants.CREATOR_LOGO, "").asInstanceOf[String]
      val framework = oldMeta.getOrDefault(ContentConstants.FRAMEWORK, "").asInstanceOf[String]

      if (!StringUtils.equalsIgnoreCase(status, "Live"))
        throw new ClientException("ERR_INVALID_CONTENT_STATUS", s"Content $sourceCollectionId must be in Live status")

      // DETERMINE NEXT VERSION
      val oldVersion = Option(oldMeta.get(ContentConstants.CONTENT_VERSION)).map(_.toString).getOrElse("v1")
      var nextVersionNum = extractVersionNumber(oldVersion) + 1

      // check contentVersionInfo list
      val versionInfoObj = oldMeta.getOrDefault(ContentConstants.CONTENT_VERSION_INFO, new java.util.ArrayList[java.util.Map[String, AnyRef]]())
      val versionList = new java.util.ArrayList[java.util.Map[String, AnyRef]]()
      versionInfoObj match {
        case list: java.util.List[_] => list.asScala.foreach(i => versionList.add(i.asInstanceOf[java.util.Map[String, AnyRef]]))
        case map: java.util.Map[_, _] => versionList.add(map.asInstanceOf[java.util.Map[String, AnyRef]])
        case s: String =>
          try {
            val parsed = JsonUtils.deserialize(s, classOf[java.util.List[java.util.Map[String, AnyRef]]])
            if (parsed != null) parsed.asScala.foreach(i => versionList.add(i))
          } catch {
            case _: Throwable =>
          }
        case _ =>
      }
      val highestExisting = versionList.asScala.toList.map { entry =>
        val v = Option(entry.get("version")).map(_.toString).getOrElse("v1")
        extractVersionNumber(v)
      }.foldLeft(0)((acc, n) => Math.max(acc, n))

      if (highestExisting >= nextVersionNum)
        nextVersionNum = highestExisting + 1
      val nextVersion = s"v$nextVersionNum"
      val contentMap = new java.util.HashMap[String, AnyRef]()
      contentMap.put(ContentConstants.NAME, newName)
      contentMap.put(ContentConstants.CREATED_BY, createdBy)
      contentMap.put(ContentConstants.CREATED_FOR, createdFor)
      contentMap.put(ContentConstants.CREATOR, creator)
      contentMap.put(ContentConstants.ORGANISATION, organisation)
      contentMap.put(ContentConstants.CHANNEL, channel)
      contentMap.put(ContentConstants.CREATOR_CONTACTS, creatorContacts)
      contentMap.put(ContentConstants.CONTENT_TYPE, contentType)
      contentMap.put(ContentConstants.PRIMARY_CATEGORY, primaryCategory)
      contentMap.put(ContentConstants.MIME_TYPE, mimeType)
      contentMap.put(ContentConstants.APP_ICON, appIcon)
      contentMap.put(ContentConstants.POSTER_IMAGE, posterImage)
      contentMap.put(ContentConstants.COURSE_CATEGORY, oldMeta.get(ContentConstants.COURSE_CATEGORY))
      contentMap.put(ContentConstants.CODE, scala.util.Random.nextInt(900000000) + 1000000000 toString)
      contentMap.put(ContentConstants.LANGUAGE, util.Arrays.asList(baseLang.capitalize))
      contentMap.put(ContentConstants.FRAMEWORK, framework)
      copyConfigurableFields(oldMeta, contentMap, copyFields)

      if (StringUtils.isNotBlank(creatorLogo)) {
        contentMap.put(ContentConstants.CREATOR_LOGO, creatorLogo)
      }
      contentMap.put(ContentConstants.PREVIOUS_VERSION_COURSE_ID, sourceCollectionId)
      contentMap.put(ContentConstants.CONTENT_VERSION, nextVersion)

      val createReq = new Request()
      createReq.setOperation("createContent")
      createReq.setRequest(contentMap)
      createReq.setContext(new java.util.HashMap[String, AnyRef]() {{
        put("graph_id", "domain")
        put("version", "1.0")
        put("objectType", "Collection")
        put("schemaName", "collection")
      }})
      val id = oldMeta.get(ContentConstants.IDENTIFIER)
      create(createReq).flatMap { createResp =>
        try {
          if (StringUtils.isNotBlank(createdBy)) {
            NotificationManager.sendNotification(
              "PUBLISHED_NEW_VERSION",
              "ALERT",
              List(createdBy),
              oldMeta.get("name").toString,
              Map[String, Any]("id" -> id)
            )
            logger.info(s"[RETIRE-NOTIFY][SUCCESS] contentId=$id, userId=$createdBy")
          } else {
            logger.warn(s"[RETIRE-NOTIFY][SKIPPED] No userIdRaised found for contentId=$id")
          }
        } catch {
          case e: Exception =>
            logger.error(s"[RETIRE-NOTIFY][FAILED] contentId=$id", e)
        }
        val newCourseId = createResp.get(ContentConstants.IDENTIFIER).asInstanceOf[String]
        copyAccessSettingsForNewCourse(sourceCollectionId, newCourseId)
          .map { _ =>
            val response = ResponseHandler.OK()
            response.put("newVersionId", newCourseId)
            response.put("previousVersionId", sourceCollectionId)
            response.put(ContentConstants.CONTENT_VERSION, nextVersion)
            response
          }
      }
    }
  }

  private def extractVersionNumber(v: String): Int = {
    if (v == null) return 1
    val s = v.toLowerCase.trim
    val VersionRegex = ".*?v?\\s*(\\d+)(?:\\.\\d+)?$".r
    s match {
      case VersionRegex(n) => try {
        n.toInt
      } catch {
        case _: Throwable => 1
      }
      case _ => 1
    }
  }

  def create(request: Request): Future[Response] = {
    populateDefaultersForCreation(request)
    RequestUtil.restrictProperties(request)
    val startDateTimeStr = request.getRequest.getOrDefault("startDateTime", "").asInstanceOf[String]
    val endDateTimeStr = request.getRequest.getOrDefault("endDateTime", "").asInstanceOf[String]
    if (StringUtils.isNotBlank(startDateTimeStr) && StringUtils.isNotBlank(endDateTimeStr)) {
      try {
        val inputUtcFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSXX")
        val outputIstFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSZ")
        val istZoneId = ZoneId.of("Asia/Kolkata")

        val startDateTimeUtc = ZonedDateTime.parse(startDateTimeStr, inputUtcFormatter)
        val startDateTimeIst = startDateTimeUtc.withZoneSameInstant(istZoneId)
        val formattedStartDateTimeIst = startDateTimeIst.format(outputIstFormatter)
        val startDateTimeEpochMillis = startDateTimeIst.toInstant.toEpochMilli

        request.getRequest.put("startDateTime", formattedStartDateTimeIst)
        request.getRequest.put("startDateTimeInEpoch", startDateTimeEpochMillis.asInstanceOf[java.lang.Long])

        val endDateTimeUtc = ZonedDateTime.parse(endDateTimeStr, inputUtcFormatter)
        val endDateTimeIst = endDateTimeUtc.withZoneSameInstant(istZoneId)
        val formattedEndDateTimeIst = endDateTimeIst.format(outputIstFormatter)
        val endDateTimeEpochMillis = endDateTimeIst.toInstant.toEpochMilli

        request.getRequest.put("endDateTime", formattedEndDateTimeIst)
        request.getRequest.put("endDateTimeInEpoch", endDateTimeEpochMillis.asInstanceOf[java.lang.Long])
      } catch {
        case ex: Exception =>
          return Future.successful(ResponseHandler.
            ERROR(ResponseCode.CLIENT_ERROR,
              "ERR_INVALID_DATE_FORMAT",
              "startDateTime or endDateTime is not in the expected format yyyy-MM-dd'T'HH:mm:ss.SSSXX"))
      }
    }
    request.getRequest.put("cqfVersion", System.currentTimeMillis().toString)
    DataNode.create(request, dataModifier).map(node => {
      ResponseHandler.OK.put("identifier", node.getIdentifier).put("node_id", node.getIdentifier)
        .put("versionKey", node.getMetadata.get("versionKey"))
    })
  }

  def dataModifier(node: Node): Node = {
    if(node.getMetadata.containsKey("trackable") &&
      node.getMetadata.getOrDefault("trackable", new java.util.HashMap[String, AnyRef]).asInstanceOf[java.util.Map[String, AnyRef]].containsKey("enabled") &&
      "Yes".equalsIgnoreCase(node.getMetadata.getOrDefault("trackable", new java.util.HashMap[String, AnyRef]).asInstanceOf[java.util.Map[String, AnyRef]].getOrDefault("enabled", "").asInstanceOf[String])) {
      node.getMetadata.put("contentType", "Course")
    }
    node
  }

  def populateDefaultersForCreation(request: Request) = {
    setDefaultsBasedOnMimeType(request, ContentParams.create.name)
    setDefaultLicense(request)
  }

  private def setDefaultsBasedOnMimeType(request: Request, operation: String): Unit = {
    val mimeType = request.get(ContentParams.mimeType.name).asInstanceOf[String]
    if (StringUtils.isNotBlank(mimeType) && operation.equalsIgnoreCase(ContentParams.create.name)) {
      if (StringUtils.equalsIgnoreCase("application/vnd.ekstep.plugin-archive", mimeType)) {
        val code = request.get(ContentParams.code.name).asInstanceOf[String]
        if (null == code || StringUtils.isBlank(code)) throw new ClientException("ERR_PLUGIN_CODE_REQUIRED", "Unique code is mandatory for plugins")
        request.put(ContentParams.identifier.name, request.get(ContentParams.code.name))
      }
      else request.put(ContentParams.osId.name, "org.ekstep.quiz.app")
      if (mimeType.endsWith("archive") || mimeType.endsWith("vnd.ekstep.content-collection") || mimeType.endsWith("epub")) request.put(ContentParams.contentEncoding.name, ContentParams.gzip.name)
      else request.put(ContentParams.contentEncoding.name, ContentParams.identity.name)
      if (mimeType.endsWith("youtube") || mimeType.endsWith("x-url")) request.put(ContentParams.contentDisposition.name, ContentParams.online.name)
      else request.put(ContentParams.contentDisposition.name, ContentParams.inline.name)
    }
  }

  private def setDefaultLicense(request: Request): Unit = {
    if (StringUtils.isEmpty(request.getRequest.getOrDefault("license", "").asInstanceOf[String])) {
      val cacheKey = "channel_" + request.getRequest.getOrDefault("channel", "").asInstanceOf[String] + "_license"
      val defaultLicense = RedisCache.get(cacheKey, null, 0)
      if (StringUtils.isNotEmpty(defaultLicense)) request.getRequest.put("license", defaultLicense)
      else println("Default License is not available for channel: " + request.getRequest.getOrDefault("channel", "").asInstanceOf[String])
    }
  }

  private def copyAccessSettingsForNewCourse(oldCourseId: String, newCourseId: String)(implicit ec: ExecutionContext): Future[Unit] = {
    val keySpace = Platform.getString(ContentConstants.SUNBIRD_COURSE_KEYSPACE, "sunbird_courses")
    val table    = Platform.getString(ContentConstants.ACCESS_SETTING_RULES_V2_TABLE, "access_setting_rules_v2")
    val accessRuleStore = new ExternalStore(
      keySpace = keySpace,
      table = table,
      primaryKey = java.util.Arrays.asList(ContentConstants.CONTEXT_ID, ContentConstants.CONTEXT_ID_TYPE)
    )
    val readColumns = List(
      ContentConstants.CONTEXT_ID_TYPE,
      ContentConstants.CONTEXT_DATA,
      ContentConstants.IS_ARCHIVED
    )
    val propsMapping: scala.collection.immutable.Map[String, String] =
      scala.collection.immutable.Map(ContentConstants.CONTEXT_DATA -> "string")
    val sourceId: String = oldCourseId

    accessRuleStore
      .read(
        identifier = sourceId,
        extProps = readColumns,
        propsMapping = propsMapping
      )
      .flatMap { readResp =>
        if (readResp.getResponseCode == ResponseCode.OK) {

          val insertMap = new java.util.HashMap[String, AnyRef]()

          // Primary key for new row
          insertMap.put(ContentConstants.IDENTIFIER, newCourseId)

          // Copy remaining fields as-is
          val contextIdType: String =
            Option(readResp.get(ContentConstants.CONTEXT_ID_TYPE))
              .map(_.toString)
              .filter(_.nonEmpty)
              .getOrElse("Course")
          insertMap.put(ContentConstants.CONTEXT_ID_TYPE, contextIdType)

          val contextDataRaw = readResp.get(ContentConstants.CONTEXT_DATA)

          val updatedContextDataString: String = try {
            val parsed: java.util.Map[String, AnyRef] =
              contextDataRaw match {
                case s: String =>
                  JsonUtils.deserialize(s, classOf[java.util.Map[String, AnyRef]])
                case m: java.util.Map[_, _] =>
                  m.asInstanceOf[java.util.Map[String, AnyRef]]
                case _ => null
              }

            if (parsed != null) {
              parsed.put(ContentConstants.CONTENT_ID, newCourseId)
              JsonUtils.serialize(parsed)
            } else {
              contextDataRaw.toString
            }
          } catch {
            case e: Exception =>
              logger.warn("[ACCESS-SETTINGS] Failed to parse contextdata, using raw string", e)
              contextDataRaw.toString
          }
          insertMap.put(ContentConstants.CONTEXT_DATA, updatedContextDataString)
          insertMap.put(ContentConstants.IS_ARCHIVED, readResp.get(ContentConstants.IS_ARCHIVED))

          accessRuleStore.insert(insertMap, propsMapping).map(_ => ())
        } else {
          // No record exists → nothing to copy
          Future.successful(())
        }
      }
      .recover {
        case e: Exception =>
          logger.error(
            s"[ACCESS-SETTINGS][COPY-FAILED] oldCourseId=$oldCourseId, newCourseId=$newCourseId",
            e
          )
          ()
      }
  }

  def isRetirementScheduled(request: Request): Future[Response] = {
    ExtendedRetireManager.isRetirementScheduled(request)
  }

  def decideRetirementRequest(request: Request)(implicit ec: ExecutionContext, oec: OntologyEngineContext): Future[Response] = {
    logger.info("Inside decideRetirementRequest method of RetireManager")
    validateDecideRetirementRequest(request)
    val outerMap = request.getRequest
    val reqMap = Option(outerMap.get(ContentConstants.RQST))
      .map(_.asInstanceOf[java.util.Map[String, AnyRef]])
      .getOrElse(
        throw new ClientException(
          ContentConstants.ERR_INVALID_REQUEST,
          "Request body is missing."
        )
      )
    val contentId = Option(reqMap.get(ContentConstants.CONTENT_ID))
      .map(_.toString.trim)
      .filter(org.apache.commons.lang3.StringUtils.isNotBlank)
      .getOrElse(
        throw new ClientException(
          ContentConstants.ERR_INVALID_CONTENT_ID,
          ContentConstants.ERR_CONTENT_ID_MISSING
        )
      )
    val action = Option(reqMap.get(ContentConstants.ACTION))
      .map(_.toString.trim.toUpperCase)
      .getOrElse(
        throw new ClientException(
          ContentConstants.ERR_INVALID_REQUEST,
          "Action is missing"
        )
      )
    val externalProperties: List[String] =
      Platform.config.getStringList(ContentConstants.RETIREMENT_READ_COLUMNS)
        .asScala
        .toList
    val propertyTypeMapping =
      scala.collection.immutable.Map.empty[String, String]
    for {
      _ <- ExtendedRetireManager.isRetirementScheduled(request).map(_ => ())
      readResp <- retirementRequestStore.read(contentId, externalProperties, propertyTypeMapping)
      result <- {
        if (readResp.getResponseCode != ResponseCode.OK) {
          Future.successful(ResponseHandler.ERROR(ResponseCode.CLIENT_ERROR, "NOT_FOUND", "Retirement request not found"))
        } else {
          val dbRow = readResp.getResult.asInstanceOf[java.util.Map[String, AnyRef]]
          val requestId = dbRow.get(ContentConstants.RQST_ID).toString
          val approvedBy = extractUserId(request)
          val today = LocalDate.now()
          val lastEnrollmentIso =
            toIsoDate(dbRow.get(ContentConstants.LAST_ENROLLMENT_DATE_RQST))
          val retirementIso =
            toIsoDate(dbRow.get(ContentConstants.RETIREMENT_DATE_RQST))
          val lastEnrollmentDateFetched =
            ZonedDateTime.parse(lastEnrollmentIso, ISO_FORMATTER).toLocalDate
          val retirementDateFetched =
            ZonedDateTime.parse(retirementIso, ISO_FORMATTER).toLocalDate
          val finalRetirementDate =
            if (lastEnrollmentDateFetched.isBefore(today)) {
              val gap = ChronoUnit.DAYS.between(lastEnrollmentDateFetched, retirementDateFetched)
              today.plusDays(gap)
            } else {
              retirementDateFetched
            }
          val effectiveLastEnrollmentDate =
            if (lastEnrollmentDateFetched.isBefore(today)) today else lastEnrollmentDateFetched
          dbRow.put(
            ContentConstants.RETIREMENT_DATE_RQST,
            toCassandraLocalDate(finalRetirementDate)
          )
          dbRow.put(
            ContentConstants.LAST_ENROLLMENT_DATE_RQST,
            toCassandraLocalDate(effectiveLastEnrollmentDate)
          )
          val updateRow = buildAuditRowFromDecisionResult(
            contentId = contentId,
            result = dbRow,
            action = action,
            approvedBy = approvedBy
          )
          updateRetirementRequestByCompositeKey(
            contentId = contentId,
            requestId = requestId,
            approvedBy = approvedBy,
            keySpace = Platform.getString(ContentConstants.SUNBIRD_COURSE_KEYSPACE, "sunbird_courses"),
            table = Platform.getString(ContentConstants.CONTENT_RETIREMENT_RQST_TABLE, "content_retirement_requests"),
            action = action,
            result = dbRow
          ).flatMap { _ =>

            // Then insert audit log
            ExtendedRetireManager.createRetirementAuditLog(updateRow).flatMap { _ =>

              markContentPendingRetirement(
                request = request,
                retirementResult = dbRow,
                action = action
              ).map { resp =>
                logger.info(s"[RETIRE-DECIDE][CONTENT-UPDATE][SUCCESS] contentId=$contentId, action=$action")
                resp
              }
            }
          }
        }
      }
    } yield {
      logger.info(
        s"[RETIRE-DECIDE][SUCCESS] contentId=$contentId, action=$action"
      )
      ResponseHandler.OK
        .put("node_id", contentId)
        .put("identifier", contentId)
    }
  }

  private def validateDecideRetirementRequest(request: Request): Unit = {
    val outerMap = request.getRequest
    val reqMap = Option(outerMap.get(ContentConstants.RQST))
      .map(_.asInstanceOf[java.util.Map[String, AnyRef]])
      .getOrElse(throw new ClientException(
        ContentConstants.ERR_INVALID_REQUEST,
        "Request body is missing."
      ))
    Option(reqMap.get(ContentConstants.CONTENT_ID))
      .map(_.toString.trim)
      .filter(StringUtils.isNotBlank)
      .getOrElse(throw new ClientException(
        ContentConstants.ERR_INVALID_CONTENT_ID,
        ContentConstants.ERR_CONTENT_ID_MISSING
      ))
    val action = Option(reqMap.get(ContentConstants.ACTION))
      .map(_.toString.trim.toUpperCase)
      .filter(StringUtils.isNotBlank)
      .getOrElse(throw new ClientException(
        ContentConstants.ERR_INVALID_REQUEST,
        "Action is mandatory."
      ))
    if (!Set("APPROVE", "REJECT").contains(action)) {
      throw new ClientException(
        ContentConstants.ERR_INVALID_REQUEST,
        s"Invalid action: $action. Allowed values are APPROVE or REJECT."
      )
    }
    Option(reqMap.get(ContentConstants.COMMENT))
      .map(_.toString.trim)
      .filter(StringUtils.isNotBlank)
      .getOrElse(throw new ClientException(
        ContentConstants.ERR_INVALID_REQUEST,
        "Comment is mandatory."
      ))
  }

  private def extractUserId(req: Request): String = {
    val fromContext = Option(req.getContext.get("X-Authenticated-Userid"))
      .map(_.toString)
      .filter(StringUtils.isNotBlank)
    if (fromContext.isDefined) return fromContext.get
    val params = req.getParams
    if (params != null && params.getUid != null)
      return params.getUid
    ""
  }

  private def buildAuditRowFromDecisionResult(contentId: String, result: java.util.Map[String, AnyRef], action: String, approvedBy: String): java.util.Map[String, AnyRef] = {
    val nowTs = new java.sql.Timestamp(System.currentTimeMillis())
    val auditRow = new java.util.HashMap[String, AnyRef]()

    auditRow.put(ContentConstants.IDENTIFIER, contentId)
    auditRow.put(ContentConstants.RQST_ID, result.get(ContentConstants.RQST_ID))
    auditRow.put(ContentConstants.USER_ID_RAISED_FIELD, result.get(ContentConstants.USER_ID_RAISED_FIELD))
    auditRow.put(ContentConstants.RSN_FOR_RETIREMENT, result.get(ContentConstants.RSN_FOR_RETIREMENT))
    auditRow.put(ContentConstants.LST_ENR_DATE, result.get(ContentConstants.LST_ENR_DATE))
    auditRow.put(ContentConstants.RET_DATE, result.get(ContentConstants.RET_DATE))

    // fields
    auditRow.put(ContentConstants.STATUS, action)
    auditRow.put(ContentConstants.REVIEWED_BY, approvedBy)
    auditRow.put(ContentConstants.REVIEWED_AT, nowTs)
    auditRow.put(ContentConstants.REVIEWED_COMMENT, action)
    auditRow
  }

  private def updateRetirementRequestByCompositeKey(
                                                     keySpace: String,
                                                     table: String,
                                                     contentId: String,
                                                     requestId: String,
                                                     approvedBy: String,
                                                     action : String,
                                                     result: java.util.Map[String, AnyRef]
                                                   )(implicit ec: ExecutionContext): Future[Response] = {

    val update = QueryBuilder.update(keySpace, table)
    update.where
      .and(QueryBuilder.eq(ContentConstants.RETITEMENT_PRIMARY_KEY, contentId))
      .and(QueryBuilder.eq(ContentConstants.RQST_ID, requestId))
    val (approvedFlag, statusValue) =
      action match {
        case ContentConstants.APPROVE =>
          (java.lang.Boolean.TRUE, ContentConstants.APPROVED_KEY)
        case ContentConstants.REJECT =>
          (java.lang.Boolean.FALSE, ContentConstants.REJECTED)
        case _ =>
          throw new ClientException(
            ContentConstants.ERR_INVALID_REQUEST,
            s"Invalid action for retirement decision: $action"
          )
      }
    val now = new java.util.Date()
    val cassandraApprovedDate: CassandraLocalDate =
      CassandraLocalDate.fromMillisSinceEpoch(now.getTime)
    update
      .`with`(QueryBuilder.set(ContentConstants.APPROVED, java.lang.Boolean.TRUE))
      .and(QueryBuilder.set(ContentConstants.APPROVED_BY_RQST, approvedBy))
      .and(QueryBuilder.set(ContentConstants.APPROVED_AT, new java.util.Date()))
      .and(QueryBuilder.set(ContentConstants.STATUS, statusValue))
      .and(QueryBuilder.set(ContentConstants.APPROVED_COMMENT, action))
      .and(QueryBuilder.set(ContentConstants.LAST_ENROLLMENT_DATE_RQST, result.get(ContentConstants.LAST_ENROLLMENT_DATE_RQST)))
      .and(QueryBuilder.set(ContentConstants.RETIREMENT_DATE_RQST, result.get(ContentConstants.RETIREMENT_DATE_RQST)))
      .and(QueryBuilder.set(ContentConstants.APPROVED_DATE, cassandraApprovedDate))

    CassandraConnector.getSession
      .executeAsync(update)
      .asScala
      .map { _ =>
        logger.info(
          s"[RETIRE-DECIDE][UPDATE-SUCCESS] contentId=$contentId, requestId=$requestId, approvedBy=$approvedBy"
        )
        ResponseHandler.OK()
      }

  }

  def markContentPendingRetirement(request: Request, retirementResult: java.util.Map[String, AnyRef], action: String)
                                  (implicit ec: ExecutionContext, oec: OntologyEngineContext): Future[Response] = {
    val outerMap = request.getRequest
    val reqMap = Option(outerMap.get("request"))
      .map(_.asInstanceOf[java.util.Map[String, AnyRef]])
      .getOrElse(
        throw new ClientException(
          ContentConstants.ERR_INVALID_REQUEST,
          "Request body is missing."
        )
      )
    val id = Option(reqMap.get(ContentConstants.CONTENT_ID))
      .map(_.toString.trim)
      .filter(StringUtils.isNotBlank)
      .getOrElse(
        throw new ClientException(
          ContentConstants.ERR_INVALID_CONTENT_ID,
          ContentConstants.ERR_CONTENT_ID_MISSING
        )
      )

    val lastEnrollmentDate =
      retirementResult.get(ContentConstants.LAST_ENROLLMENT_DATE_RQST)

    val retirementDate =
      retirementResult.get(ContentConstants.RETIREMENT_DATE_RQST)

    val readReq = new Request()
    readReq.setContext(new util.HashMap[String, AnyRef]() {{
      put("graph_id", "domain")
      put("version", "1.0")
      put("objectType", "Content")
      put("schemaName", "content")
    }})
    readReq.put("identifier", id)
    readReq.setObjectType("Content")
    readReq.put(ContentConstants.MODE, "read")
    DataNode.read(readReq).flatMap { node =>
      if (node == null)
        throw new ClientException(
          ContentConstants.ERR_INVALID_CONTENT_ID,
          s"Content is not found for identifier: $id"
        )
      val metadata = node.getMetadata
      val status = Option(metadata.get("status")).map(_.toString).getOrElse("")
      if (StringUtils.isBlank(status))
        throw new ClientException(
          "ERR_METADATA_ISSUE",
          s"Content metadata error, status is blank for identifier: ${node.getIdentifier}"
        )
      var notificationType = "RETIRE_APPROVED"
      action match {
        case ContentConstants.APPROVE =>
          request.getRequest.put(
            ContentConstants.CONTENT_RETIREMENT_STS,
            ContentConstants.PENDING_RETIREMENT
          )
          if (lastEnrollmentDate != null) {
            request.getRequest.put(
              ContentConstants.LAST_ENROLLMENT_DATE,
              toOffsetTimestamp(toLocalDate(lastEnrollmentDate))
            )
          }
          if (retirementDate != null){
            request.getRequest.put(
              ContentConstants.RETIREMENT_DATE,
              toOffsetTimestamp(toLocalDate(retirementDate))
            )
          }
        case ContentConstants.REJECT =>
          request.getRequest.put(
            ContentConstants.CONTENT_RETIREMENT_STS,
            ContentConstants.REJECTED
          )
          notificationType = "RETIRE_REJECTED"
      }
      request.setContext(new java.util.HashMap[String, AnyRef]() {{
        put("graph_id", "domain")
        put("version", "1.0")
        put("objectType", "Collection")
        put("schemaName", "collection")
      }})
      request.getRequest.put("versionKey", metadata.get("versionKey"))
      RequestUtil.restrictProperties(request)
      request.getContext.put(ContentConstants.IDENTIFIER, id)
      try {
        val requestedBy =
          Option(retirementResult.get(ContentConstants.USER_ID_RAISED_FIELD))
            .map(_.toString)
            .getOrElse("")

        if (StringUtils.isNotBlank(requestedBy)) {
          NotificationManager.sendNotification(
            notificationType,
            "ALERT",
            List(requestedBy),
            node.getMetadata.get("name").toString,
            Map[String, Any]("id" -> id)
          )
          logger.info(s"[RETIRE-NOTIFY][SUCCESS] contentId=$id, userId=$requestedBy")
        } else {
          logger.warn(s"[RETIRE-NOTIFY][SKIPPED] No userIdRaised found for contentId=$id")
        }
      } catch {
        case e: Exception =>
          logger.error(s"[RETIRE-NOTIFY][FAILED] contentId=$id", e)
      }

      systemUpdate(request).map { updatedResp =>
        logger.info(
          s"[RETIRE-DECIDE][CONTENT-UPDATE] action=$action, contentId=$id"
        )
        ResponseHandler.OK
          .put("identifier", id)
          .put("status", action)
      }
    }
  }


  private val OUTPUT_FORMATTER =
    DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSZ")
  private def toOffsetTimestamp(value: AnyRef): String = {
    val zone = ZoneId.systemDefault()
    value match {
      case d: java.util.Date =>
        ZonedDateTime
          .ofInstant(d.toInstant, zone)
          .format(OUTPUT_FORMATTER)
      case d: LocalDate =>
        d.atStartOfDay(zone)
          .format(OUTPUT_FORMATTER)
      case s: String if s.nonEmpty =>
        Try {
          LocalDate.parse(s)
            .atStartOfDay(zone)
            .format(OUTPUT_FORMATTER)
        }
          .orElse {
            Try {
              ZonedDateTime
                .parse(s)
                .withZoneSameInstant(zone)
                .format(OUTPUT_FORMATTER)
            }
          }
          .getOrElse {
            throw new IllegalArgumentException(
              s"Unsupported date format: $s"
            )
          }
      case _ =>
        throw new IllegalArgumentException(
          s"Unsupported date value: $value"
        )
    }
  }

  private def toLocalDate(value: AnyRef): LocalDate = {
    value match {
      case date: com.datastax.driver.core.LocalDate =>
        LocalDate.of(date.getYear, date.getMonth, date.getDay)
      case dateString: String =>
        LocalDate.parse(dateString)
      case _ =>
        throw new IllegalArgumentException(s"Unsupported date type: $value")
    }
  }

  def systemUpdate(request: Request): Future[Response] = {
    val identifier = request.getContext.get("identifier").asInstanceOf[String]
    RequestUtil.validateRequest(request)
    RedisCache.delete(hierarchyPrefix + request.get("rootId"))
    RedisCache.delete(identifier)

    val readReq = new Request(request)
    val identifiers = new util.ArrayList[String](){{
      add(identifier)
      if (!identifier.endsWith(".img"))
        add(identifier.concat(".img"))
    }}
    readReq.put("identifiers", identifiers)
    DataNode.list(readReq).flatMap(response => {
      val objectType = request.getContext.get("objectType").asInstanceOf[String]
      if (objectType.toLowerCase.equals("collection"))
        DataNode.systemUpdate(request, response, "content", Option(HierarchyManager.getHierarchy))
      else
        DataNode.systemUpdate(request, response,"", None)
    }).map(node => {
      try {
        val reviewStatus = Option(request.get(ContentConstants.REVIEW_STATUS)).map(_.toString).getOrElse("")
        if (ContentConstants.REVIEWED.equalsIgnoreCase(reviewStatus) || ContentConstants.SEND_TO_PUBLISH.equalsIgnoreCase(reviewStatus)) {
          NotificationManager.sendNotification(
            ContentConstants.CONTENT_EDITED,
            ContentConstants.UPDATE,
            List(node.getMetadata.get(ContentConstants.CREATED_BY).asInstanceOf[String]),
            node.getMetadata.get(ContentConstants.NAME).asInstanceOf[String],
            Map[String, Any](ContentConstants.ID -> identifier)
          )
        }
      } catch {
        case e: Exception => logger.info("Error while sending notification ", e)
      }
      ResponseHandler.OK.put("identifier", identifier).put("status", "success")
    })
  }

  // Routes a "systemUpdate" request to the real ContentActor
  private def dispatchSystemUpdate(request: Request): Future[Response] = {
    val timeoutMillis = Platform.getLong("actor.timeoutMillisec", 120000L)
    logger.info(
      s"[SYSTEM-UPDATE-DISPATCH] operation=${request.getOperation} " +
      s"context=${request.getContext} body=${request.getRequest}"
    )
    Patterns.ask(getContext().actorSelection("/user/contentActor"), request, timeoutMillis)
      .map(_.asInstanceOf[Response])
      .map { response =>
        logger.info(
          s"[SYSTEM-UPDATE-DISPATCH] responseCode=${response.getResponseCode} " +
          s"result=${response.getResult} params=${response.getParams}"
        )
        if (response.getResponseCode != ResponseCode.OK) {
          val err = Option(response.getParams).map(_.getErr).getOrElse("ERR_SYSTEM_UPDATE_FAILED")
          val errmsg = Option(response.getParams).map(_.getErrmsg).getOrElse("systemUpdate failed")
          throw new ClientException(err, errmsg)
        }
        response
      }
  }

  private val COURSE_ASSESSMENT_CATEGORY = "Course Assessment"
  private val PRACTICE_QUESTION_SET_CATEGORY = "Practice Question Set"

  def syncDuration(request: Request): Future[Response] = {
    val courseId = request.getContext.get(ContentConstants.IDENTIFIER).asInstanceOf[String]
    if (StringUtils.isBlank(courseId))
      throw new ClientException(ContentConstants.ERR_INVALID_CONTENT_ID, ContentConstants.ERR_CONTENT_ID_MISSING)
    logger.info(s"[DURATION-SYNC] Started for courseId=$courseId")
    // ---------------- COURSE READ ----------------
    val courseReadReq = new Request()
    courseReadReq.setContext(
      new util.HashMap[String, AnyRef]() {{
        put(ContentConstants.GRAPH_ID, "domain")
        put(ContentConstants.VERSION, "1.0")
        put(ContentConstants.OBJECT_TYPE, ContentConstants.CONTENT_OBJECT_TYPE)
        put(ContentConstants.SCHEMA_NAME, ContentConstants.CONTENT_SCHEMA_NAME)
      }}
    )
    courseReadReq.put(ContentConstants.IDENTIFIER, courseId)
    courseReadReq.put(ContentConstants.MODE, "read")
    DataNode.read(courseReadReq).flatMap { courseNode =>
      val metadata = courseNode.getMetadata
      val primaryCategory = Option(metadata.get(ContentConstants.PRIMARY_CATEGORY)).map(_.toString).getOrElse("")
      if (!durationSyncAllowedCategories.exists(_.equalsIgnoreCase(primaryCategory)))
        throw new ClientException("ERR_UNSUPPORTED_PRIMARY_CATEGORY",
          s"Duration sync is not supported for courseId=$courseId with primaryCategory='$primaryCategory'. Allowed categories: ${durationSyncAllowedCategories.mkString(", ")}"
        )
      val leafNodes: List[String] =
        Option(metadata.get("leafNodes")) match {
          case Some(list: util.List[_]) =>
            list.asScala.map(_.toString).toList
          case Some(arr: Array[_]) =>
            arr.map(_.toString).toList
          case _ =>
            List.empty[String]
        }
      logger.info(s"Leaf nodes : $leafNodes")
      // ---------------- READ ALL LEAF NODES ----------------
      val leafReadFuture =
        Future.sequence {
          leafNodes.map { identifier =>
            val readReq = new Request()
            readReq.setContext(
              new util.HashMap[String, AnyRef]() {{
                put(ContentConstants.GRAPH_ID, "domain")
                put(ContentConstants.VERSION, "1.0")
                put(ContentConstants.OBJECT_TYPE, ContentConstants.CONTENT_OBJECT_TYPE)
                put(ContentConstants.SCHEMA_NAME, ContentConstants.CONTENT_SCHEMA_NAME)
              }}
            )
            readReq.put(ContentConstants.IDENTIFIER, identifier)
            readReq.put(ContentConstants.MODE, "read")
            DataNode.read(readReq)
          }
        }
      leafReadFuture.flatMap { nodes =>
        val totalDuration = nodes.foldLeft(0.0) { (sum, node) =>
          val nodeMetadata = node.getMetadata
          val primaryCategory = Option(nodeMetadata.get(ContentConstants.PRIMARY_CATEGORY)).map(_.toString).getOrElse("")
          def readDoubleField(field: String): Option[Double] =
            Option(nodeMetadata.get(field)).flatMap(x => Try(x.toString.toDouble).toOption)
          val duration = primaryCategory match {
            case ContentConstants.LEARNING_RESOURCE =>
              readDoubleField(ContentConstants.DURATION).getOrElse(0.0)
            case COURSE_ASSESSMENT_CATEGORY | PRACTICE_QUESTION_SET_CATEGORY =>
              readDoubleField(ContentConstants.EXPECTED_DURATION).getOrElse(0.0)
            case _ =>
              val fallback = readDoubleField(ContentConstants.DURATION)
                .orElse(readDoubleField(ContentConstants.EXPECTED_DURATION))
                .getOrElse(0.0)
              logger.warn(
                s"[DURATION-SYNC] Unrecognized primaryCategory='$primaryCategory' " +
                s"for nodeId=${node.getIdentifier}; using fallback duration=$fallback"
              )
              fallback
          }
          logger.info(s"Node=${node.getIdentifier}, category=$primaryCategory, duration=$duration")
          sum + duration
        }
        val durationStr =
          if (totalDuration == totalDuration.toLong)
            totalDuration.toLong.toString
          else
            totalDuration.toString
        logger.info(s"Calculated duration = $durationStr")
        // ---------------- UPDATE REQUEST ----------------
        val updatePayload = new util.HashMap[String, AnyRef]() {{
          put(ContentConstants.IDENTIFIER, courseId)
          put(ContentConstants.VERSION_KEY, metadata.get(ContentConstants.VERSION_KEY))
          put(ContentConstants.DURATION, durationStr)
          put(ContentConstants.ROOT_ID, courseId)
        }}
        val updateReq = new Request()
        updateReq.setOperation("systemUpdate")
        updateReq.setContext(
          new util.HashMap[String, AnyRef]() {{
            put(ContentConstants.GRAPH_ID, "domain")
            put(ContentConstants.VERSION, "1.0")
            put(ContentConstants.OBJECT_TYPE, "Collection")
            put(ContentConstants.SCHEMA_NAME, "collection")
            put(ContentConstants.IDENTIFIER, courseId)
            put("skipValidation", Boolean.box(true))
          }}
        )
        updateReq.setRequest(updatePayload)
        dispatchSystemUpdate(updateReq).map { _ =>
          RedisCache.delete(hierarchyPrefix + courseId)
          ResponseHandler.OK
            .put(ContentConstants.IDENTIFIER, courseId)
            .put(ContentConstants.DURATION, durationStr)
        }
      }
    }
  }

  def replaceVideo(request: Request): Future[Response] = {
    val resourceId = Option(request.get(ContentConstants.RESOURCE_ID)).map(_.toString.trim).getOrElse("")
    val courseId = Option(request.get(ContentConstants.COURSE_ID)).map(_.toString.trim).getOrElse("")
    val videoUrl = Option(request.get("videoUrl")).map(_.toString.trim).getOrElse("")
    val durationStr = Option(request.get(ContentConstants.DURATION)).map(_.toString.trim).getOrElse("")
    if (StringUtils.isBlank(resourceId) || StringUtils.isBlank(courseId) || StringUtils.isBlank(videoUrl) || StringUtils.isBlank(durationStr))
      throw new ClientException(ContentConstants.ERR_INVALID_REQUEST, "resourceId,courseId videoUrl and duration are required")
    logger.info(s"[REPLACE-VIDEO] Started for resourceId=$resourceId courseId=$courseId videoUrl=$videoUrl duration=$durationStr")

    val courseValidationFuture: Future[Unit] =
      if (StringUtils.isNotBlank(courseId)) {
        val courseReadReq = new Request()
        courseReadReq.setContext(
          new util.HashMap[String, AnyRef]() {{
            put(ContentConstants.GRAPH_ID, "domain")
            put(ContentConstants.VERSION, "1.0")
            put(ContentConstants.OBJECT_TYPE, "Collection")
            put(ContentConstants.SCHEMA_NAME, "collection")
          }}
        )
        courseReadReq.put(ContentConstants.IDENTIFIER, courseId)
        courseReadReq.put(ContentConstants.MODE, ContentConstants.EDIT_MODE)
        DataNode.read(courseReadReq).map { courseNode =>
          val status = Option(courseNode.getMetadata.get(ContentConstants.STATUS)).map(_.toString).getOrElse("")
          if (StringUtils.equalsIgnoreCase(status, "Draft"))
            throw new ClientException("ERR_CONTENT_DRAFT_STATUS",
              s"Course $courseId is in Draft status. Cannot replace video while a draft edit is pending."
            )
        }
      } else Future.successful(())

    val resourceReadReq = new Request()
    resourceReadReq.setContext(
      new util.HashMap[String, AnyRef]() {{
        put(ContentConstants.GRAPH_ID, "domain")
        put(ContentConstants.VERSION, "1.0")
        put(ContentConstants.OBJECT_TYPE, ContentConstants.CONTENT_OBJECT_TYPE)
        put(ContentConstants.SCHEMA_NAME, ContentConstants.CONTENT_SCHEMA_NAME)
      }}
    )
    resourceReadReq.put(ContentConstants.IDENTIFIER, resourceId)
    resourceReadReq.put(ContentConstants.MODE, "read")

    courseValidationFuture.flatMap { _ =>
      DataNode.read(resourceReadReq).flatMap { resourceNode =>
        val versionKey = resourceNode.getMetadata.get(ContentConstants.VERSION_KEY)
        val lastPublishedBy = Option(resourceNode.getMetadata.get(ContentConstants.LAST_PUBLISHED_BY)).map(_.toString).getOrElse("")
        val storageKey = deriveCloudStorageKey(videoUrl)

        val updatePayload = new util.HashMap[String, AnyRef]() {{
          put(ContentConstants.IDENTIFIER, resourceId)
          put(ContentConstants.VERSION_KEY, versionKey)
          put(ContentConstants.PREVIEW_URL, videoUrl)
          put(ContentConstants.ARTIFACT_URL, videoUrl)
          put(ContentConstants.DOWNLOAD_URL, videoUrl)
          put(ContentConstants.CLOUD_STORAGE_KEY, storageKey)
          put(ContentConstants.S3_KEY, storageKey)
          put(ContentConstants.DURATION, durationStr)
        }}
        val updateReq = new Request()
        updateReq.setOperation("systemUpdate")
        updateReq.setContext(
          new util.HashMap[String, AnyRef]() {{
            put(ContentConstants.GRAPH_ID, "domain")
            put(ContentConstants.VERSION, "1.0")
            put(ContentConstants.OBJECT_TYPE, ContentConstants.CONTENT_OBJECT_TYPE)
            put(ContentConstants.SCHEMA_NAME, ContentConstants.CONTENT_SCHEMA_NAME)
            put(ContentConstants.IDENTIFIER, resourceId)
            put("skipValidation", Boolean.box(true))
          }}
        )
        updateReq.setRequest(updatePayload)
        systemUpdate(updateReq).flatMap { _ =>
          val hierarchyUpdates = new util.HashMap[String, AnyRef]() {{
            put(ContentConstants.PREVIEW_URL, videoUrl)
            put(ContentConstants.ARTIFACT_URL, videoUrl)
            put(ContentConstants.DOWNLOAD_URL, videoUrl)
            put(ContentConstants.CLOUD_STORAGE_KEY, storageKey)
            put(ContentConstants.S3_KEY, storageKey)
            put(ContentConstants.DURATION, durationStr)
          }}
          val hierarchySyncFuture =
            if (StringUtils.isNotBlank(courseId))
              syncHierarchyLeafNode(courseId, resourceId, hierarchyUpdates)
            else {
              logger.warn(s"[REPLACE-VIDEO] courseId missing, skipping hierarchy sync for resourceId=$resourceId")
              Future.successful(())
            }
          hierarchySyncFuture.map { _ =>
            publishResource(resourceId, lastPublishedBy)
            ResponseHandler.OK
              .put(ContentConstants.RESOURCE_ID, resourceId)
              .put(ContentConstants.COURSE_ID, courseId)
              .put(ContentConstants.DURATION, durationStr)
          }
        }
      }
    }
  }

  private def publishResource(resourceId: String, publisher: String): Unit = {
    try {
      val contentMap = new util.HashMap[String, AnyRef]()
      contentMap.put(ContentConstants.PUBLISHER, publisher)
      contentMap.put(ContentConstants.LAST_PUBLISHED_BY, publisher)
      val requestMap = new util.HashMap[String, AnyRef]()
      requestMap.put(ContentConstants.CONTENT, contentMap)
      val wrapperMap = new util.HashMap[String, AnyRef]()
      wrapperMap.put("request", requestMap)
      val requestBody = JsonUtils.serialize(wrapperMap)
      logger.info(s"Publish Request Body: $requestBody")
      val baseUrl = Platform.getString("vm_learning_service_base_url", "http://localhost:9002/learning-service/")
      val publishEndpoint = Platform.getString("content_publish_end_point", "content/v3/publish")
      val url = s"$baseUrl$publishEndpoint/$resourceId"
      val response = new HttpUtil().post(url, requestBody)
      logger.info(s"Publish Response: ${response.status}, ${response.body}")
    } catch {
      case e: Exception => logger.error(s"Failed to publish resource: $resourceId", e)
    }
  }

  private def syncHierarchyLeafNode(courseId: String, leafId: String, updates: util.Map[String, AnyRef]): Future[Unit] = {
    val hierarchyReq = new Request()
    hierarchyReq.setContext(
      new util.HashMap[String, AnyRef]() {{
        put(ContentConstants.GRAPH_ID, "domain")
        put(ContentConstants.VERSION, "1.0")
        put(ContentConstants.OBJECT_TYPE, "Collection")
        put(ContentConstants.SCHEMA_NAME, "collection")
      }}
    )

    HierarchyManager.fetchHierarchy(hierarchyReq, courseId).flatMap { hierarchyMap =>
      if (hierarchyMap == null || hierarchyMap.isEmpty) {
        logger.warn(s"[REPLACE-VIDEO] No hierarchy found in Cassandra for courseId=$courseId, skipping hierarchy sync")
        Future.successful(())
      } else {
        // `hierarchyMap` IS the already-deserialized hierarchy document (fetchHierarchy already
        // pulled the "hierarchy" column and parsed its JSON) - map it to a mutable object model.
        val hierarchyData: util.Map[String, AnyRef] = new util.HashMap[String, AnyRef](hierarchyMap.asJava)

        val children = hierarchyData
          .getOrDefault("children", new util.ArrayList[util.Map[String, AnyRef]]())
          .asInstanceOf[util.List[util.Map[String, AnyRef]]]

        val found = updateLeafNodeFieldsInHierarchy(children, leafId, updates)

        if (!found) {
          logger.warn(s"[REPLACE-VIDEO] leafId=$leafId not found in hierarchy of courseId=$courseId, skipping hierarchy sync")
          Future.successful(())
        } else {
          // put the (mutated in-place) children back into the full document
          hierarchyData.put("children", children)

          // ---- serialize the whole object back to JSON ----
          val updatedHierarchyJson = JsonUtils.serialize(hierarchyData)

          val saveReq = new Request(hierarchyReq)
          saveReq.put("hierarchy", updatedHierarchyJson)
          saveReq.put("identifier", courseId)

          oec.graphService.saveExternalProps(saveReq).map { _ =>
            RedisCache.delete(hierarchyPrefix + courseId)
            logger.info(s"[REPLACE-VIDEO] Synced hierarchy leaf node leafId=$leafId for courseId=$courseId")
          }
        }
      }
    }
  }

  private def updateLeafNodeFieldsInHierarchy(children: util.List[util.Map[String, AnyRef]], leafId: String, updates: util.Map[String, AnyRef]): Boolean = {
    if (children == null || children.isEmpty) false
    else children.asScala.exists { content =>
      val identifier = Option(content.get("identifier")).map(_.toString).getOrElse("")
      if (StringUtils.equalsIgnoreCase(leafId, identifier)) {
        content.putAll(updates)
        true
      } else {
        val childChildren = content.getOrDefault("children", new util.ArrayList[util.Map[String, AnyRef]]())
          .asInstanceOf[util.List[util.Map[String, AnyRef]]]
        updateLeafNodeFieldsInHierarchy(childChildren, leafId, updates)
      }
    }
  }

  private def deriveCloudStorageKey(videoUrl: String): String = {
    val marker = "content/"
    val idx = videoUrl.indexOf(marker)
    if (idx < 0)
      throw new ClientException(
        "ERR_INVALID_VIDEO_URL",
        s"videoUrl does not contain expected path segment '$marker': $videoUrl"
      )
    videoUrl.substring(idx)
  }

  def getRetirementStatus(request: Request)(implicit ec: ExecutionContext): Future[Response] = {
    logger.info("[RETIREMENT-STATUS] Inside getRetirementStatus")
    import scala.collection.JavaConverters._
    val reqMap: java.util.Map[String, AnyRef] =
      Option(request.getRequest)
        .getOrElse(
          throw new ClientException(
            ContentConstants.ERR_INVALID_REQUEST,
            "Request body is missing"
          )
        )
    val contentIds: List[String] =
      Option(reqMap.get("contentId"))
        .map(_.asInstanceOf[java.util.List[String]].asScala.toList)
        .getOrElse(
          throw new ClientException(
            ContentConstants.ERR_INVALID_REQUEST,
            "contentId is missing"
          )
        )
    logger.info(
      s"[RETIREMENT-STATUS][REQUEST] contentIds=${contentIds.mkString(",")}"
    )
    val externalProperties: List[String] =
      Platform.config
        .getStringList(ContentConstants.RETIREMENT_READ_COLUMNS)
        .asScala
        .toList
    val propertiesMapping: scala.collection.immutable.Map[String, String] =
      scala.collection.immutable.Map.empty
    retirementRequestStore
      .read(contentIds, externalProperties, propertiesMapping)
      .map { resp: Response =>
        logger.info(
          s"[RETIREMENT-STATUS][SUCCESS] responseCode=${resp.getResponseCode}"
        )
        val fetchedData =
          resp.getResult.asInstanceOf[java.util.Map[String, AnyRef]]
        val contentList = buildRetirementStatusResponse(fetchedData)
        ResponseHandler.OK
          .put("content", contentList)
      }
  }

  private def buildRetirementStatusResponse(fetchedData: java.util.Map[String, AnyRef]): java.util.List[java.util.Map[String, AnyRef]] = {
    import scala.collection.JavaConverters._
    fetchedData.asScala.map {
      case (contentId: String, rowAny: AnyRef) =>
        val retirementData =
          rowAny.asInstanceOf[java.util.Map[String, AnyRef]]
        val updatedData: java.util.Map[String, AnyRef] =
          new java.util.HashMap[String, AnyRef]()
        // always present
        updatedData.put(ContentConstants.CONTENT_ID, contentId)
        Option(retirementData.get(ContentConstants.LAST_ENROLLMENT_DATE_RQST))
          .foreach { v =>
            updatedData.put(
              ContentConstants.LAST_ENROLLMENT_DATE,
              toIsoDate(v)
            )
          }
        Option(retirementData.get(ContentConstants.RETIREMENT_DATE_RQST))
          .foreach { v =>
            updatedData.put(
              ContentConstants.RETIREMENT_DATE,
              toIsoDate(v)
            )
          }
        Option(retirementData.get(ContentConstants.STATUS))
          .foreach { result =>
            updatedData.put(
              ContentConstants.STATUS,
              result.toString
            )
          }
        Option(retirementData.get(ContentConstants.RSN_FOR_RETIREMENT))
          .foreach { result =>
            updatedData.put(
              ContentConstants.REASON,
              result
            )
          }
        Option(retirementData.get(ContentConstants.USER_ID_RAISED_FIELD))
          .foreach { result =>
            updatedData.put(
              ContentConstants.USER_ID_RAISED,
              result
            )
          }
        updatedData
    }.toList.asJava
  }

  private val ISO_FORMATTER =
    DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSXXX")

  private def toIsoDate(value: AnyRef): String = {
    value match {
      case date: com.datastax.driver.core.LocalDate =>
        JLocalDate
          .of(date.getYear, date.getMonth, date.getDay)
          .atStartOfDay()
          .atZone(ZoneOffset.UTC)
          .format(ISO_FORMATTER)
      case date: java.util.Date =>
        date.toInstant
          .atZone(ZoneOffset.UTC)
          .format(ISO_FORMATTER)
      case _ =>
        null
    }
  }

  def copyConfigurableFields(oldMeta: java.util.Map[String, AnyRef], targetMap: java.util.Map[String, AnyRef], fieldsToCopy: Set[String]): Unit = {
    fieldsToCopy.foreach { field =>
      Option(oldMeta.get(field)) match {
        case Some(b: java.lang.Boolean) =>
          targetMap.put(field, b)
        case Some(s: String) if StringUtils.isNotBlank(s) =>
          targetMap.put(field, s)
        case Some(l: java.util.List[_]) =>
          targetMap.put(field, l)
        case Some(m: java.util.Map[_, _]) =>
          targetMap.put(field, m.asInstanceOf[AnyRef])

        // Ignore everything else safely
        case _ =>
      }
    }
  }

  /**
   * Extended read operation for Learning Pathway that enriches milestones with course hierarchy and assessment details.
   * Implements Redis caching with key pattern: extended_read_learningpathway_{{identifier}}
   *
   * Flow:
   * 1. Check Redis cache for existing enriched data
   * 2. If not cached, perform standard content read
   * 3. Check if content is a Learning Pathway with milestones_v1
   * 4. Extract course IDs and assessment IDs from all milestones
   * 5. Fetch course data (with hierarchy) and assessment data in parallel
   * 6. Merge fetched data back into milestone structure
   * 7. Cache the enriched response and return
   *
   * @param request Request with identifier
   * @return Future[Response] with enriched milestone data
   */
  def extendedRead(request: Request): Future[Response] = {
    //Extract identifier and build cache key
    val identifier = request.getRequest.getOrDefault(ContentConstants.IDENTIFIER, "").asInstanceOf[String]
    val cacheKey = s"${ContentConstants.EXTENDED_READ_CONTENT_CACHE_KEY_PREFIX}$identifier"
    val responseSchemaName: String = request.getContext.getOrDefault(ContentConstants.RESPONSE_SCHEMA_NAME, "").asInstanceOf[String]
    val contentKey = if (responseSchemaName.isEmpty) ContentConstants.CONTENT else responseSchemaName
    //Check Redis cache. A Redis error is treated as a miss.
    // Only the published read is cached: a mode=edit read returns the draft and must never be stored under this key
    val useCache = isPublishedRead(request)
    val cachedData = if (!useCache) null else try RedisCache.get(cacheKey) catch {
      case e: Exception =>
        logger.error(s"[extendedRead] Redis read failed for $identifier, reading from the database", e)
        null
    }
    if (cachedData != null && cachedData.nonEmpty) {
      try {
        val cachedResponse = JsonUtils.deserialize(cachedData, classOf[Response])
        val cachedContent = Option(cachedResponse.getResult.get(contentKey))
          .collect { case m: util.Map[_, _] => m.asInstanceOf[util.Map[String, AnyRef]] }.orNull
        // The cache holds the full node, so the access checks run on every hit. An entry without the
        // full-node mark (written before this change, with only the configured fields) is rebuilt as on a miss.
        if (null != cachedContent && null != cachedResponse.getResult.remove(EXTENDED_READ_FULL_NODE_KEY)) {
          checkReadAccess(cachedContent, request)
          // Initialize params if null (required for BaseController.setResponseEnvelope)
          if (cachedResponse.getParams == null) {
            val params = new org.sunbird.common.dto.ResponseParams()
            params.setStatus(org.sunbird.common.dto.ResponseParams.StatusType.successful.name())
            cachedResponse.setParams(params)
          }
          return Future.successful(toClientResponse(cachedResponse, cachedContent, contentKey))
        }
      } catch {
        case e: ClientException => return Future.failed(e)
        case e: Exception =>
          logger.warn(s"[extendedRead] Cache deserialization failed for $identifier", e)
      }
    }
    //Cache miss - read the full node from the database
    readFullNode(request).flatMap { contentMetadata =>
      // Checked before the enrichment, so a refused read costs no further reads. It is not cached.
      checkReadAccess(contentMetadata, request)
      val response: Response = ResponseHandler.OK
      response.put(contentKey, contentMetadata)
      //Get course category and check if enrichment is needed
      val courseCategory = contentMetadata.getOrDefault(ContentConstants.COURSE_CATEGORY, "").asInstanceOf[String]
      //Check if this course category should have children enrichment
      val enrichmentFuture = if (enrichChildrenCategories.exists(enrichCat => StringUtils.equalsIgnoreCase(enrichCat, courseCategory))) {
        //Category is in enrichment list - perform enrichment
        logger.info(s"[extendedRead] Enriching children for category: $courseCategory, identifier: $identifier")
        enrichContentChildren(identifier, courseCategory, contentMetadata, response, contentKey, request)
      }else{
        //Category not in enrichment list - return content as is
        logger.info(s"[extendedRead] Skipping children enrichment for category: $courseCategory, identifier: $identifier")
        Future.successful(response)
      }
      //Cache the enriched full response, then trim it for the caller
      enrichmentFuture.map { enrichedResponse =>
        try {
          enrichedResponse.getResult.put(EXTENDED_READ_FULL_NODE_KEY, java.lang.Boolean.TRUE)
          val serializedResponse = JsonUtils.serialize(enrichedResponse)
          if (useCache) RedisCache.set(cacheKey, serializedResponse, extendedContentReadCacheTTL)
        } catch {
          case e: Exception =>
            logger.error(s"[extendedRead] Cache set failed for $identifier", e)
        } finally {
          enrichedResponse.getResult.remove(EXTENDED_READ_FULL_NODE_KEY)
        }
        toClientResponse(enrichedResponse, contentMetadata, contentKey)
      }
    }.recover {
      case e: ClientException =>
        logger.error(s"[extendedRead] ClientException for $identifier: ${e.getMessage}", e)
        throw e
      case e: Exception =>
        logger.error(s"[extendedRead] Exception for $identifier: ${e.getMessage}", e)
        throw e
      case e: Throwable =>
        logger.error(s"[extendedRead] Final recover for identifier=$identifier", e)
        throw e
    }
  }

  private val SECURE_SETTINGS = "secureSettings"
  // Internal: marks a cached entry that holds the full node. Stored in the cache only, never returned.
  private val EXTENDED_READ_FULL_NODE_KEY = "_fullNode"

  /**
   * Reads the node with no field filter, so the cached copy always has visibility and secureSettings for
   * the access checks. The configured list is still passed to the read so that fields kept outside Neo4j
   * are fetched.
   */
  private def readFullNode(request: Request): Future[util.Map[String, AnyRef]] = {
    request.getRequest.put(ContentConstants.FIELDS, contentEnrichmentFields)
    DataNode.read(request).map { node =>
      val metadata: util.Map[String, AnyRef] = NodeUtil.serialize(node, new util.ArrayList[String](),
        node.getObjectType.toLowerCase.replace("image", ""), request.getContext.get("version").asInstanceOf[String])
      metadata.put("identifier", node.getIdentifier.replace(".img", ""))
      metadata.get(SECURE_SETTINGS) match {
        case s: String if StringUtils.isNotBlank(s) => metadata.put(SECURE_SETTINGS, JsonUtils.deserialize(s, classOf[java.util.Map[String, AnyRef]]))
        case _ =>
      }
      metadata
    }
  }

  /** The same checks as read(): private content is refused, and org-limited content is read only by users of those orgs. */
  private def checkReadAccess(metadata: util.Map[String, AnyRef], request: Request): Unit = {
    if (StringUtils.equalsIgnoreCase(metadata.get("visibility").asInstanceOf[String], "Private"))
      throw new ClientException("ERR_ACCESS_DENIED", "content visibility is private, hence access denied")
    val orgs: util.List[String] = metadata.get(SECURE_SETTINGS) match {
      case m: util.Map[_, _] => m.asInstanceOf[util.Map[String, AnyRef]].get("organisation") match {
        case l: util.List[_] => l.asInstanceOf[util.List[String]]
        case _ => new util.ArrayList[String]
      }
      case _ => new util.ArrayList[String]
    }
    if (CollectionUtils.isNotEmpty(orgs) && !orgs.contains(request.getRequest.getOrDefault("x-user-channel-id", "").asInstanceOf[String]))
      throw new ClientException("ERR_ACCESS_DENIED", "User is not allowed to read this content.")
  }

  /**
   * Trims the full node to what extended read returns: the configured fields, identifier and languageCode,
   * and what the enrichment added. Adds live batch counts for a blended program.
   */
  private def toClientResponse(response: Response, content: util.Map[String, AnyRef], contentKey: String): Response = {
    val courseCategory = content.getOrDefault(ContentConstants.COURSE_CATEGORY, "").asInstanceOf[String]
    val keep = new util.HashSet[String](contentEnrichmentFields)
    keep.add("identifier")
    keep.add("languageCode")
    keep.add(ContentConstants.PRELIMINARY_ASSESSMENT_DETAIL)
    if (enrichChildrenCategories.exists(c => StringUtils.equalsIgnoreCase(c, courseCategory)))
      keep.add(ContentConstants.CHILDREN)
    content.keySet.retainAll(keep)
    if (StringUtils.equalsIgnoreCase(courseCategory, ContentConstants.BLENDED_PROGRAM))
      enrichBatchStats(response, contentKey)
    response
  }

  /**
   * Enriches milestones by fetching course read + hierarchy data and assessment read data.
   *
   * Process:
   * 1. Extract all unique course IDs from all milestones
   * 2. Extract all unique assessment IDs from all milestones
   * 3. Fetch course data (with hierarchy children) in parallel for all course IDs
   * 4. Fetch assessment data in parallel for all assessment IDs
   * 5. Merge fetched data back into respective milestone objects
   *
   * @param milestones List of milestone objects (each may contain courses and assessmentDetail)
   * @param request    Original request context (used for authentication, version, etc.)
   * @return Future[List] of enriched milestone objects with full course and assessment data
   */
  private def enrichMilestonesWithHierarchy(milestones: util.List[util.Map[String, AnyRef]], request: Request): Future[util.List[util.Map[String, AnyRef]]] = {
    //Convert Java List to Scala List for easier processing
    val milestonesList = JavaConverters.asScalaIteratorConverter(milestones.iterator()).asScala.toList
    //Extract all unique course IDs from all milestones
    // Each milestone may have a "courses" array with multiple course objects
    val allCourseIds = milestonesList.flatMap { milestone =>
      if (milestone.containsKey(ContentConstants.COURSES) && milestone.get(ContentConstants.COURSES) != null) {
        val courses = milestone.get(ContentConstants.COURSES).asInstanceOf[util.List[util.Map[String, AnyRef]]]
        JavaConverters.asScalaIteratorConverter(courses.iterator()).asScala
          .map(_.getOrDefault(ContentConstants.IDENTIFIER, "").asInstanceOf[String])
          .filter(_.nonEmpty)
          .toList
      } else {
        List.empty[String]
      }
    }.distinct
    // Extract all unique assessment IDs from all milestones
    // Each milestone may have an "assessmentDetail" object with an identifier
    val allAssessmentIds = milestonesList.flatMap { milestone =>
      if (milestone.containsKey(ContentConstants.ASSESSMENT_DETAIL) && milestone.get(ContentConstants.ASSESSMENT_DETAIL) != null) {
        val assessmentDetail = milestone.get(ContentConstants.ASSESSMENT_DETAIL).asInstanceOf[util.Map[String, AnyRef]]
        val identifier = assessmentDetail.getOrDefault(ContentConstants.IDENTIFIER, "").asInstanceOf[String]
        if (identifier.nonEmpty) List(identifier) else List.empty[String]
      } else {
        List.empty[String]
      }
    }.distinct
    //Fetch all course data in parallel (includes hierarchy children)
    val courseDataFuture = Future.sequence(
      allCourseIds.map { courseId =>
        fetchCourseWithHierarchy(courseId, request).map(data => courseId -> data)
      }
    ).map(_.toMap)
    //  Fetch all assessment data in parallel using assessmentReadFields
    val assessmentDataFuture = Future.sequence(
      allAssessmentIds.map { assessmentId =>
        fetchAssessmentRead(assessmentId, request).map(data => assessmentId -> data)
      }
    ).map(_.toMap)
    //Wait for both course and assessment data, then merge into milestones
    for {
      courseMap <- courseDataFuture
      assessmentMap <- assessmentDataFuture
    } yield {
      //Iterate through each milestone and enrich with fetched data
      val enrichedList = milestonesList.map { milestone =>
        val enrichedMilestone = new util.HashMap[String, AnyRef](milestone)
        //Enrich courses in this milestone
        if (milestone.containsKey(ContentConstants.COURSES) && milestone.get(ContentConstants.COURSES) != null) {
          val courses = milestone.get(ContentConstants.COURSES).asInstanceOf[util.List[util.Map[String, AnyRef]]]
          val enrichedCourses = JavaConverters.asScalaIteratorConverter(courses.iterator()).asScala.map { course =>
            // Use "identifier" field for course ID (new milestone format)
            val courseId = course.getOrDefault(ContentConstants.IDENTIFIER, "").asInstanceOf[String]
            val enrichedCourse = new util.HashMap[String, AnyRef](course)
            // Merge fetched course data (includes hierarchy children)
            if (courseId.nonEmpty && courseMap.contains(courseId)) {
              val courseData = courseMap(courseId)
              // Defensive: Check if courseData is accidentally a Response object (shouldn't happen, but handle gracefully)
              if (courseData.containsKey("result") && courseData.containsKey("responseCode") && courseData.containsKey("params")) {
                logger.warn(s"[enrichMilestones] Course data for $courseId is incorrectly a Response object - extracting content")
                val result = courseData.get("result").asInstanceOf[util.Map[String, AnyRef]]
                if (result != null && result.containsKey(ContentConstants.CONTENT)) {
                  enrichedCourse.putAll(result.get(ContentConstants.CONTENT).asInstanceOf[util.Map[String, AnyRef]])
                }
              } else {
                // Normal case: courseData is a Map
                enrichedCourse.putAll(courseData)
              }
            }
            enrichedCourse.asInstanceOf[util.Map[String, AnyRef]]
          }.toList
          enrichedMilestone.put(ContentConstants.COURSES, JavaConverters.seqAsJavaListConverter(enrichedCourses).asJava)
        }
        //Enrich assessment in this milestone
        if (milestone.containsKey(ContentConstants.ASSESSMENT_DETAIL) && milestone.get(ContentConstants.ASSESSMENT_DETAIL) != null) {
          val assessmentDetail = milestone.get(ContentConstants.ASSESSMENT_DETAIL).asInstanceOf[util.Map[String, AnyRef]]
          val assessmentId = assessmentDetail.getOrDefault(ContentConstants.IDENTIFIER, "").asInstanceOf[String]
          val enrichedAssessment = new util.HashMap[String, AnyRef](assessmentDetail)
          // Merge fetched assessment data
          if (assessmentId.nonEmpty && assessmentMap.contains(assessmentId)) {
            enrichedAssessment.putAll(assessmentMap(assessmentId))
          }
          enrichedMilestone.put(ContentConstants.ASSESSMENT_DETAIL, enrichedAssessment)
        }
        enrichedMilestone.asInstanceOf[util.Map[String, AnyRef]]
      }
      //Convert enriched Scala list back to Java List and return
      JavaConverters.seqAsJavaListConverter(enrichedList).asJava
    }
  }

  /**
   * Filters children to only include configured fields (for response optimization).
   * Uses childrenFields configuration to limit which fields are returned in hierarchy children.
   *
   * Purpose: Reduces response payload size by filtering out unnecessary fields from children nodes.
   *
   * @param children List of child content objects (may contain many fields)
   * @return Filtered list with only configured fields from application.conf
   */
  private def filterChildrenFields(children: AnyRef): AnyRef = {
    children match {
      case list: util.List[_] =>
        val filteredList = new util.ArrayList[util.Map[String, AnyRef]]()
        list.asScala.foreach {
          case child: util.Map[_, _] =>
            val childMap = child.asInstanceOf[util.Map[String, AnyRef]]
            val filteredChild = new util.HashMap[String, AnyRef]()
            // Only include fields that are configured in contentHierarchyFields
            contentHierarchyFields.foreach { field =>
              if (childMap.containsKey(field)) {
                filteredChild.put(field, childMap.get(field))
              }
            }
            filteredList.add(filteredChild)
          case _ =>
        }
        filteredList
      case _ =>
        children
    }
  }

  /**
   * Fetches course read data + hierarchy children.
   * Does NOT cache - caching happens at extendedRead level to avoid double caching.
   *
   * Process:
   * 1. Fetch course metadata from Neo4j (DataNode.read)
   * 2. Fetch hierarchy children from Cassandra (HierarchyManager.getHierarchy)
   * 3. Filter children to include only configured fields
   * 4. Merge course metadata + children and return
   *
   * Note: Course data comes from Neo4j, hierarchy structure comes from Cassandra
   * Caching strategy: Only extendedRead caches the complete Response to avoid redundant cache entries
   *
   * @param courseId        Course identifier
   * @param originalRequest Request context (authentication, version, etc.)
   * @return Future[Map] with course read data and filtered children from hierarchy
   */
  private def fetchCourseWithHierarchy(courseId: String, originalRequest: Request): Future[util.Map[String, AnyRef]] = {
    val readRequest = new Request(originalRequest)
    readRequest.put(ContentConstants.IDENTIFIER, courseId)
    readRequest.put(ContentConstants.FIELDS, childrenContentEnrichmentFields)
    val hierarchyRequest = new Request(originalRequest)
    hierarchyRequest.getRequest.put(ContentConstants.IDENTIFIER, courseId)
    hierarchyRequest.getRequest.put(ContentConstants.ROOT_ID, courseId)
    //Fetch course metadata from Neo4j
    val readFuture = DataNode.read(readRequest).map { node =>
      val fields = childrenContentEnrichmentFields
      val version = originalRequest.getContext.getOrDefault(ContentConstants.VERSION, "").asInstanceOf[String]
      val metadata = NodeUtil.serialize(node, fields, node.getObjectType.toLowerCase.replace("image", ""), version)
      metadata.put(ContentConstants.IDENTIFIER, node.getIdentifier.replace(".img", ""))
      metadata
    }
    //Fetch hierarchy structure from Cassandra (hierarchy_store.content_hierarchy)
    val hierarchyFuture = HierarchyManager.getHierarchy(hierarchyRequest).map { hierarchyResponse =>
      if (hierarchyResponse.getResponseCode == ResponseCode.OK) {
        val responseSchemaName: String = originalRequest.getContext.getOrDefault(ContentConstants.RESPONSE_SCHEMA_NAME, "").asInstanceOf[String]
        val contentKey = if (responseSchemaName.isEmpty) ContentConstants.CONTENT else responseSchemaName
        val hierarchyData = hierarchyResponse.getResult.get(contentKey).asInstanceOf[util.Map[String, AnyRef]]
        // Extract children array from hierarchy response
        if (hierarchyData != null && hierarchyData.containsKey(ContentConstants.CHILDREN)) {
          Some(hierarchyData.get(ContentConstants.CHILDREN))
        } else {
          None
        }
      } else {
        logger.warn(s"[fetchCourse] Hierarchy not found in Cassandra for $courseId: ${hierarchyResponse.getResponseCode} - content may not be published or have no hierarchy")
        None
      }
    }.recover {
      case e: Exception =>
        logger.info(s"[fetchCourse] Hierarchy fetch exception for $courseId (content may not have hierarchy): ${e.getMessage}")
        None
    }
    //Wait for both futures and merge results
    for {
      courseData <- readFuture
      children <- hierarchyFuture
    } yield {
      children.foreach { c =>
        val filteredChildren = filterChildrenFields(c)
        courseData.put(ContentConstants.CHILDREN, filteredChildren)
      }
      courseData
    }
  }.recover {
    case e: Exception =>
      logger.error(s"[fetchCourse] Failed to fetch $courseId", e)
      val errorMap = new util.HashMap[String, AnyRef]()
      errorMap.put(ContentConstants.IDENTIFIER, courseId)
      errorMap.put(ContentConstants.ERROR, s"Failed to fetch: ${e.getMessage}")
      errorMap
  }

  /**
   * Fetches content read data for an assessment.
   * Implements Redis caching with key pattern: extended_read_assessment_{{assessmentId}}
   *
   * Process:
   * 1. Check Redis cache for pre-computed assessment data
   * 2. If not cached, fetch assessment metadata from Neo4j (DataNode.read)
   * 3. Serialize node to include only configured enrichment fields
   * 4. Cache the result and return
   *
   * Note: Unlike courses, assessments don't have hierarchy children, so we only fetch metadata from Neo4j.
   * Assessments are leaf nodes in the content hierarchy and don't require Cassandra hierarchy lookup.
   *
   * @param assessmentId    Assessment identifier
   * @param originalRequest Request context (authentication, version, etc.)
   * @return Future[Map] with assessment metadata (no children)
   */
  private def fetchContentRead(assessmentId: String, originalRequest: Request): Future[util.Map[String, AnyRef]] = {
    // Build cache key and check Redis cache
    val cacheKey = s"${ContentConstants.EXTENDED_READ_ASSESSMENT_CACHE_KEY_PREFIX}$assessmentId"
    val useCache = isPublishedRead(originalRequest)
    val cachedData = if (useCache) RedisCache.get(cacheKey) else null
    if (cachedData != null && cachedData.nonEmpty) {
      try {
        val cachedMap = JsonUtils.deserialize(cachedData, classOf[java.util.Map[String, AnyRef]])
        return Future.successful(cachedMap)
      } catch {
        case e: Exception =>
          logger.warn(s"[fetchAssessment] Cache deserialization failed for $assessmentId", e)
      }
    }
    val readRequest = new Request(originalRequest)
    readRequest.put(ContentConstants.IDENTIFIER, assessmentId)
    readRequest.put(ContentConstants.FIELDS, contentEnrichmentFields)
    // Fetch assessment metadata from Neo4j graph database
    DataNode.read(readRequest).map { node =>
      val fields = contentEnrichmentFields
      val version = originalRequest.getContext.getOrDefault(ContentConstants.VERSION, "").asInstanceOf[String]
      val metadata = NodeUtil.serialize(node, fields, node.getObjectType.toLowerCase.replace("image", ""), version)
      metadata.put(ContentConstants.IDENTIFIER, node.getIdentifier.replace(".img", ""))
      try {
        val serializedData = JsonUtils.serialize(metadata)
        if (useCache) RedisCache.set(cacheKey, serializedData, extendedContentReadCacheTTL)
      } catch {
        case e: Exception =>
          logger.error(s"[fetchAssessment] Cache set failed for $assessmentId", e)
      }
      metadata
    }.recover {
      case e: Exception =>
        logger.error(s"[fetchAssessment] Failed to fetch $assessmentId", e)
        val errorMap = new util.HashMap[String, AnyRef]()
        errorMap.put(ContentConstants.IDENTIFIER, assessmentId)
        errorMap.put(ContentConstants.ERROR, s"Failed to fetch: ${e.getMessage}")
        errorMap
    }
  }

  def read(request: Request): Future[Response] = {
    val responseSchemaName: String = request.getContext.getOrDefault(ContentConstants.RESPONSE_SCHEMA_NAME, "").asInstanceOf[String]
    val fields: util.List[String] = request.get("fields") match {
      case fieldsList: util.List[_] => fieldsList.asInstanceOf[util.List[String]]
      case fieldsStr: String => JavaConverters.seqAsJavaListConverter(fieldsStr.split(",").filter(field => StringUtils.isNotBlank(field) && !StringUtils.equalsIgnoreCase(field, "null"))).asJava
      case _ => new util.ArrayList[String]()
    }
    request.getRequest.put("fields", fields)
    DataNode.read(request).map(node => {
      val metadata: util.Map[String, AnyRef] = NodeUtil.serialize(node, fields, node.getObjectType.toLowerCase.replace("image", ""), request.getContext.get("version").asInstanceOf[String])
      metadata.put("identifier", node.getIdentifier.replace(".img", ""))
      if (StringUtils.equalsIgnoreCase(metadata.get("visibility").asInstanceOf[String],"Private")) {
        throw new ClientException("ERR_ACCESS_DENIED", "content visibility is private, hence access denied")
      }
      var sa = metadata.get("secureSettings")
      var securityAttribute : util.Map[String, AnyRef] = new util.HashMap[String, AnyRef]
      if(sa.isInstanceOf[String]) {
        securityAttribute = JsonUtils.deserialize(sa.asInstanceOf[String], classOf[java.util.Map[String, AnyRef]])
        metadata.put("secureSettings", securityAttribute)
      } else if (sa.isInstanceOf[util.Map[String, AnyRef]]) {
        securityAttribute = metadata.getOrDefault("secureSettings", new util.HashMap[String, AnyRef]).asInstanceOf[util.Map[String, AnyRef]]
      }
      //var securityAttribute : util.Map[String, AnyRef] = metadata.getOrDefault("secureSettings", new util.HashMap[String, AnyRef]).asInstanceOf[util.Map[String, AnyRef]]
      if (MapUtils.isNotEmpty(securityAttribute)) {
        var orgList : util.ArrayList[String] = securityAttribute.getOrDefault("organisation", new util.ArrayList[String]).asInstanceOf[util.ArrayList[String]]
        if (!CollectionUtils.isEmpty(orgList)) {
          //Content should be read by unique org users only.
          var userChannelId : String = request.getRequest.getOrDefault("x-user-channel-id", "").asInstanceOf[String]
          if (!orgList.contains(userChannelId)) {
            throw new ClientException("ERR_ACCESS_DENIED", "User is not allowed to read this content.")
          }
        }
      }
      val response: Response = ResponseHandler.OK
      if (responseSchemaName.isEmpty) {
        response.put("content", metadata)
      } else {
        response.put(responseSchemaName, metadata)
      }
      response
    })
  }

  /**
   * Enriches content children based on course category type.
   *
   * Strategy:
   * - Learning Pathway: Enriches milestones with course hierarchy and assessments
   * - Other categories: Fetches and adds hierarchy children to content metadata
   *
   * @param identifier Content identifier
   * @param courseCategory Course category type
   * @param contentMetadata Content metadata map
   * @param response Original response object
   * @param contentKey Key for content in response (either "content" or custom schema name)
   * @param request Original request context
   * @return Future[Response] with enriched content
   */
  private def enrichContentChildren(
                                     identifier: String,
                                     courseCategory: String,
                                     contentMetadata: util.Map[String, AnyRef],
                                     response: Response,
                                     contentKey: String,
                                     request: Request
                                   ): Future[Response] = {
    courseCategory.toLowerCase match {
      case category if StringUtils.equalsIgnoreCase(category, ContentConstants.LEARNING_PATHWAY.toLowerCase) =>
        enrichLearningPathwayContent(identifier, contentMetadata, response, contentKey, request)
      case _ =>
        enrichNormalContent(identifier, contentMetadata, response, contentKey, request)
    }
  }

  /**
   * Enriches Learning Pathway content by enriching milestones with course hierarchy and assessments.
   * Also enriches preliminary assessment if present.
   *
   * @param identifier Content identifier
   * @param contentMetadata Content metadata map
   * @param response Original response object
   * @param contentKey Key for content in response
   * @param request Original request context
   * @return Future[Response] with enriched milestones and preliminary assessment
   */
  private def enrichLearningPathwayContent(
                                           identifier: String,
                                           contentMetadata: util.Map[String, AnyRef],
                                           response: Response,
                                           contentKey: String,
                                           request: Request
                                         ): Future[Response] = {
    val milestonesFuture = if (contentMetadata.containsKey(ContentConstants.MILESTONES_V1) &&
      contentMetadata.get(ContentConstants.MILESTONES_V1) != null) {
      val milestones = parseMilestones(identifier, contentMetadata.get(ContentConstants.MILESTONES_V1))
      enrichMilestonesWithHierarchy(milestones, request).map { enrichedMilestones =>
        contentMetadata.put(ContentConstants.MILESTONES_V1, enrichedMilestones)
      }
    } else {
      logger.info(s"[enrichLearningPathwayContent] Learning Pathway has no milestones for identifier: $identifier")
      Future.successful(())
    }
    // Enrich preliminary assessment if present
    val preliminaryAssessmentFuture = enrichPreliminaryAssessment(identifier, contentMetadata, request)
    // Wait for both enrichments to complete
    for {
      _ <- milestonesFuture
      _ <- preliminaryAssessmentFuture
    } yield {
      response.getResult.put(contentKey, contentMetadata)
      response
    }
  }

  /**
   * Enriches normal content (Course, Program, etc.) by fetching and adding hierarchy children.
   *
   * @param identifier Content identifier
   * @param contentMetadata Content metadata map
   * @param response Original response object
   * @param contentKey Key for content in response
   * @param request Original request context
   * @return Future[Response] with hierarchy children
   */
  private def enrichNormalContent(
                                  identifier: String,
                                  contentMetadata: util.Map[String, AnyRef],
                                  response: Response,
                                  contentKey: String,
                                  request: Request
                                ): Future[Response] = {
    fetchCourseWithHierarchy(identifier, request).map { courseDataWithHierarchy =>
      if (courseDataWithHierarchy.containsKey(ContentConstants.CHILDREN)) {
        contentMetadata.put(ContentConstants.CHILDREN, courseDataWithHierarchy.get(ContentConstants.CHILDREN))
      }
      response.getResult.put(contentKey, contentMetadata)
      response
    }
  }

  /**
   * Parses milestones_v1 field which can be either a JSON string or a List object.
   *
   * @param identifier Content identifier (for logging)
   * @param milestonesRaw Raw milestones data (String or List)
   * @return Parsed list of milestone maps
   */
  private def parseMilestones(identifier: String, milestonesRaw: AnyRef): util.List[util.Map[String, AnyRef]] = {
    milestonesRaw match {
      case s: String =>
        JsonUtils.deserialize(s, classOf[java.util.List[java.util.Map[String, AnyRef]]])
      case list: util.List[_] =>
        list.asInstanceOf[util.List[util.Map[String, AnyRef]]]
      case _ =>
        logger.warn(s"[parseMilestones] Unexpected milestones_v1 type for identifier: $identifier")
        new util.ArrayList[util.Map[String, AnyRef]]()
    }
  }

    /**
   * Enriches preliminary assessment if present in content metadata.
   * Fetches assessment details and adds as preliminaryAssessmentDetail while keeping preliminaryAssessment.
   *
   * @param identifier Content identifier
   * @param contentMetadata Content metadata map (modified in place)
   * @param request Original request context
   * @return Future[Unit]
   */
  private def enrichPreliminaryAssessment(
                                          identifier: String,
                                          contentMetadata: util.Map[String, AnyRef],
                                          request: Request
                                        ): Future[Unit] = {
    if (contentMetadata.containsKey(ContentConstants.PRELIMINARY_ASSESSMENT) &&
      contentMetadata.get(ContentConstants.PRELIMINARY_ASSESSMENT) != null) {
      val preliminaryAssessmentId = contentMetadata.get(ContentConstants.PRELIMINARY_ASSESSMENT).asInstanceOf[String]
      if (StringUtils.isNotBlank(preliminaryAssessmentId)) {
        logger.info(s"[enrichPreliminaryAssessment] Fetching preliminary assessment: $preliminaryAssessmentId for content: $identifier")
        fetchAssessmentRead(preliminaryAssessmentId, request).map { assessmentData =>
          contentMetadata.put(ContentConstants.PRELIMINARY_ASSESSMENT_DETAIL, assessmentData)
          logger.info(s"[enrichPreliminaryAssessment] Added preliminaryAssessmentDetail for content: $identifier")
        }.recover {
          case e: Exception =>
            logger.error(s"[enrichPreliminaryAssessment] Failed to fetch preliminary assessment: $preliminaryAssessmentId for content: $identifier", e)
        }
      } else {
        logger.info(s"[enrichPreliminaryAssessment] preliminaryAssessment is blank for content: $identifier")
        Future.successful(())
      }
    } else {
      Future.successful(())
    }
  }
  private def toCassandraLocalDate(d: LocalDate): CassandraLocalDate =
    CassandraLocalDate.fromYearMonthDay(
      d.getYear,
      d.getMonthValue,
      d.getDayOfMonth
    )

  /**
   * Fetches assessment read data using configured assessment read fields.
   *
   * @param assessmentId Assessment identifier
   * @param originalRequest Request context
   * @return Future[Map] with assessment metadata
   */
  private def fetchAssessmentRead(assessmentId: String, originalRequest: Request): Future[util.Map[String, AnyRef]] = {
    val cacheKey = s"${ContentConstants.EXTENDED_READ_ASSESSMENT_CACHE_KEY_PREFIX}$assessmentId"
    val useCache = isPublishedRead(originalRequest)
    val cachedData = if (useCache) RedisCache.get(cacheKey) else null
    if (cachedData != null && cachedData.nonEmpty) {
      try {
        val cachedMap = JsonUtils.deserialize(cachedData, classOf[java.util.Map[String, AnyRef]])
        return Future.successful(cachedMap)
      } catch {
        case e: Exception =>
          logger.warn(s"[fetchAssessmentRead] Cache deserialization failed for $assessmentId", e)
      }
    }
    val readRequest = new Request(originalRequest)
    readRequest.put(ContentConstants.IDENTIFIER, assessmentId)
    readRequest.put(ContentConstants.FIELDS, assessmentReadFields)
    DataNode.read(readRequest).map { node =>
      val fields = assessmentReadFields
      val version = originalRequest.getContext.getOrDefault(ContentConstants.VERSION, "").asInstanceOf[String]
      val metadata = NodeUtil.serialize(node, fields, node.getObjectType.toLowerCase.replace("image", ""), version)
      metadata.put(ContentConstants.IDENTIFIER, node.getIdentifier.replace(".img", ""))
      
      try {
        val serializedData = JsonUtils.serialize(metadata)
        if (useCache) RedisCache.set(cacheKey, serializedData, extendedContentReadCacheTTL)
      } catch {
        case e: Exception =>
          logger.error(s"[fetchAssessmentRead] Cache set failed for $assessmentId", e)
      }
      metadata
    }.recover {
      case e: Exception =>
        logger.error(s"[fetchAssessmentRead] Failed to fetch $assessmentId", e)
        val errorMap = new util.HashMap[String, AnyRef]()
        errorMap.put(ContentConstants.IDENTIFIER, assessmentId)
        errorMap.put(ContentConstants.ERROR, s"Failed to fetch: ${e.getMessage}")
        errorMap
    }
  }

  /**
   * True for the default (published) read. The extended read caches are keyed only by identifier, so a read in
   * any other mode (e.g. mode=edit, which returns the draft) must neither read from nor write to them.
   */
  private def isPublishedRead(request: Request): Boolean = {
    val mode = Option(request.getRequest.get(ContentConstants.MODE)).map(_.toString).getOrElse("")
    StringUtils.isBlank(mode) || StringUtils.equalsIgnoreCase(mode, "read")
  }

  /**
   * Injects enrollment status counts into each batch's batchAttributes map.
   * All batches are fetched from Redis in a single pipelined round-trip using
   * hash keys of the form: bp:batch:enrollment:stats:<batchId>
   * Each hash holds approved/pending/withdrawn/rejected counts as string fields.
   * Missing or unparseable values default to 0.
   */
  private def enrichBatchStats(response: Response, contentKey: String): Unit = {
    try {
      val contentObj = response.getResult.get(contentKey)
      if (contentObj == null) return
      val meta = contentObj.asInstanceOf[util.Map[String, AnyRef]]
      val batchesRaw = meta.get(ContentConstants.BATCHES)
      if (batchesRaw == null) return
      val batches = batchesRaw.asInstanceOf[util.List[util.Map[String, AnyRef]]]
      if (batches.isEmpty) return
      val batchList = batches.asScala.toList
      val keys = batchList
        .map(b => Option(b.get(ContentConstants.BATCH_ID)).map(_.asInstanceOf[String]).getOrElse(""))
        .filter(StringUtils.isNotBlank)
        .map(id => s"${ContentConstants.BP_BATCH_ENROLLMENT_STATS_KEY_PREFIX}$id")
      if (keys.isEmpty) {
        logger.info(s"[enrichBatchStats] No valid batchIds found for contentKey=$contentKey, skipping Redis fetch")
        return
      }
      logger.info(s"[enrichBatchStats] Fetching enrollment stats for ${keys.size} batch(es) via single Redis pipeline, contentKey=$contentKey")
      val statsMap = RedisCache.hgetAllPipelined(keys, bpBatchStatsCacheIndex, bpBatchStatsPipelineChunkSize)
      batchList.foreach { batch =>
        val batchId = Option(batch.get(ContentConstants.BATCH_ID)).map(_.asInstanceOf[String]).getOrElse("")
        if (StringUtils.isNotBlank(batchId)) {
          val redisKey = s"${ContentConstants.BP_BATCH_ENROLLMENT_STATS_KEY_PREFIX}$batchId"
          val stats = statsMap.getOrElse(redisKey, new util.HashMap[String, String]())
          if (stats.isEmpty) logger.warn(s"[enrichBatchStats] No stats found in Redis for batchId=$batchId (key=$redisKey)")
          var attrsObj = batch.get(ContentConstants.BATCH_ATTRIBUTES)
          if (attrsObj == null) {
            attrsObj = new util.HashMap[String, AnyRef]()
            batch.put(ContentConstants.BATCH_ATTRIBUTES, attrsObj)
          }
          val attrs = attrsObj.asInstanceOf[util.Map[String, AnyRef]]
          def statLong(key: String): java.lang.Long =
            Long.box(Option(stats.get(key)).flatMap(s => scala.util.Try(s.toLong).toOption).getOrElse(0L))
          attrs.put(ContentConstants.TOTAL_APPROVED_COUNT, statLong(ContentConstants.STAT_APPROVED))
          attrs.put(ContentConstants.TOTAL_PENDING_COUNT, statLong(ContentConstants.STAT_PENDING))
          attrs.put(ContentConstants.TOTAL_WITHDRAWN_COUNT, statLong(ContentConstants.STAT_WITHDRAWN))
          attrs.put(ContentConstants.TOTAL_REJECTED_COUNT, statLong(ContentConstants.STAT_REJECTED))
          logger.debug(s"[enrichBatchStats] batchId=$batchId approved=${attrs.get(ContentConstants.TOTAL_APPROVED_COUNT)} pending=${attrs.get(ContentConstants.TOTAL_PENDING_COUNT)} withdrawn=${attrs.get(ContentConstants.TOTAL_WITHDRAWN_COUNT)} rejected=${attrs.get(ContentConstants.TOTAL_REJECTED_COUNT)}")
        }
      }
      logger.info(s"[enrichBatchStats] Successfully injected enrollment stats for ${keys.size} batch(es), contentKey=$contentKey")
    } catch {
      case e: Exception =>
        logger.error(s"[enrichBatchStats] Failed to enrich batch enrollment stats for contentKey=$contentKey", e)
    }
  }
}