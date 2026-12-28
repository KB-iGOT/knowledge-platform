package org.sunbird.content.actors

import java.util

import akka.actor.Props
import org.apache.commons.lang3.StringUtils
import org.scalamock.scalatest.MockFactory
import org.sunbird.cache.impl.RedisCache
import org.sunbird.cloudstore.StorageService
import org.sunbird.common.JsonUtils
import org.sunbird.common.dto.Request
import org.sunbird.common.exception.ResponseCode
import org.sunbird.graph.dac.model.Node
import org.sunbird.graph.{GraphService, OntologyEngineContext}

import scala.collection.JavaConverters._
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.Future

class TestExtendedContentActor extends BaseSpec with MockFactory {

    private val contentId = "do_ext_org_limit"
    private val cacheKey = "extended_read_content_" + contentId

    private def orgLimitedNode(): Node = getNode("Content", Some(new util.HashMap[String, AnyRef]() {
        {
            put("identifier", contentId)
            put("name", "Data Protection Basics")
            put("courseCategory", "Moderated Course")
            put("visibility", "Default")
            put("status", "Live")
            put("secureSettings", "{\"organisation\":[\"org_health\"]}")
            put("description", "Not in the configured field list")
        }
    }))

    private def extendedReadRequest(userOrg: String): Request = {
        val request = new Request()
        request.setContext(new util.HashMap[String, AnyRef]() {
            {
                put("graph_id", "domain")
                put("version", "1.0")
                put("objectType", "Content")
                put("schemaName", "content")
            }
        })
        request.setObjectType("Content")
        request.getRequest.put("identifier", contentId)
        request.getRequest.put("x-user-channel-id", userOrg)
        request.setOperation("extendedReadContent")
        request
    }

    private def graphReturning(node: Node, times: Int)(implicit oec: OntologyEngineContext): Unit = {
        val graphDB = mock[GraphService]
        (oec.graphService _).expects().returns(graphDB).anyNumberOfTimes()
        (graphDB.getNodeByUniqueId(_: String, _: String, _: Boolean, _: Request)).expects(*, *, *, *).returns(Future(node)).repeated(times)
    }

    private def cachedEntry(): util.Map[String, AnyRef] = JsonUtils.deserialize(RedisCache.get(cacheKey), classOf[util.Map[String, AnyRef]])

    private def cacheOnlyActor()(implicit ss: StorageService): Props = {
        // An actor whose graph must not be called: the answer has to come from the cache.
        val cacheOnlyOec: OntologyEngineContext = mock[OntologyEngineContext]
        val cacheOnlyGraph = mock[GraphService]
        (cacheOnlyOec.graphService _).expects().returns(cacheOnlyGraph).anyNumberOfTimes()
        (cacheOnlyGraph.getNodeByUniqueId(_: String, _: String, _: Boolean, _: Request)).expects(*, *, *, *).never()
        Props(new ExtendedContentActor()(cacheOnlyOec, ss))
    }

    "ExtendedContentActor" should "refuse an org-limited course to a user of another org on a cache miss, and not cache it" in {
        RedisCache.delete(cacheKey)
        implicit val oec: OntologyEngineContext = mock[OntologyEngineContext]
        implicit val ss: StorageService = mock[StorageService]
        graphReturning(orgLimitedNode(), 1)
        val response = callActor(extendedReadRequest("org_rural"), Props(new ExtendedContentActor()))
        assert(response.getResponseCode == ResponseCode.CLIENT_ERROR)
        assert("ERR_ACCESS_DENIED".equals(response.getParams.getErr))
        assert(StringUtils.isEmpty(RedisCache.get(cacheKey)))
    }

    it should "return only the configured fields to a user of that org, and cache the full node" in {
        RedisCache.delete(cacheKey)
        implicit val oec: OntologyEngineContext = mock[OntologyEngineContext]
        implicit val ss: StorageService = mock[StorageService]
        graphReturning(orgLimitedNode(), 1)
        val response = callActor(extendedReadRequest("org_health"), Props(new ExtendedContentActor()))
        assert(response.getResponseCode == ResponseCode.OK)
        val content = response.getResult.get("content").asInstanceOf[util.Map[String, AnyRef]]
        assert("Data Protection Basics".equals(content.get("name")))
        assert(!content.containsKey("secureSettings"))
        assert(!content.containsKey("description"))
        assert(!response.getResult.containsKey("_fullNode"))
        val cachedResult = cachedEntry().get("result").asInstanceOf[util.Map[String, AnyRef]]
        assert(true == cachedResult.get("_fullNode"))
        val cachedContent = cachedResult.get("content").asInstanceOf[util.Map[String, AnyRef]]
        assert("Not in the configured field list".equals(cachedContent.get("description")))
        val orgs = cachedContent.get("secureSettings").asInstanceOf[util.Map[String, AnyRef]].get("organisation")
        assert(orgs.asInstanceOf[util.List[String]].asScala == List("org_health"))
        RedisCache.delete(cacheKey)
    }

    it should "check access on a cache hit, without reading the database" in {
        RedisCache.delete(cacheKey)
        implicit val oec: OntologyEngineContext = mock[OntologyEngineContext]
        implicit val ss: StorageService = mock[StorageService]
        graphReturning(orgLimitedNode(), 1)
        callActor(extendedReadRequest("org_health"), Props(new ExtendedContentActor()))
        val refused = callActor(extendedReadRequest("org_rural"), cacheOnlyActor())
        assert(refused.getResponseCode == ResponseCode.CLIENT_ERROR)
        assert("ERR_ACCESS_DENIED".equals(refused.getParams.getErr))
        val allowed = callActor(extendedReadRequest("org_health"), cacheOnlyActor())
        RedisCache.delete(cacheKey)
        assert(allowed.getResponseCode == ResponseCode.OK)
        val content = allowed.getResult.get("content").asInstanceOf[util.Map[String, AnyRef]]
        assert("Data Protection Basics".equals(content.get("name")))
        assert(!content.containsKey("secureSettings"))
        assert(!content.containsKey("description"))
    }

    it should "refuse a cached course whose visibility became Private" in {
        val entry = "{\"id\":\"api.content.read\",\"ver\":\"1.0\",\"params\":{\"status\":\"successful\"},\"responseCode\":\"OK\",\"result\":{\"_fullNode\":true,\"content\":{\"identifier\":\"" + contentId + "\",\"name\":\"Data Protection Basics\",\"visibility\":\"Private\"}}}"
        RedisCache.set(cacheKey, entry, 0)
        implicit val ss: StorageService = mock[StorageService]
        val response = callActor(extendedReadRequest("org_health"), cacheOnlyActor())
        RedisCache.delete(cacheKey)
        assert(response.getResponseCode == ResponseCode.CLIENT_ERROR)
        assert("ERR_ACCESS_DENIED".equals(response.getParams.getErr))
    }

    it should "rebuild a cache entry written before the full node was cached" in {
        val oldEntry = "{\"id\":\"api.content.read\",\"ver\":\"1.0\",\"params\":{\"status\":\"successful\"},\"responseCode\":\"OK\",\"result\":{\"content\":{\"identifier\":\"" + contentId + "\",\"name\":\"Data Protection Basics\",\"courseCategory\":\"Moderated Course\"}}}"
        RedisCache.set(cacheKey, oldEntry, 0)
        implicit val oec: OntologyEngineContext = mock[OntologyEngineContext]
        implicit val ss: StorageService = mock[StorageService]
        graphReturning(orgLimitedNode(), 1)
        val response = callActor(extendedReadRequest("org_rural"), Props(new ExtendedContentActor()))
        assert(response.getResponseCode == ResponseCode.CLIENT_ERROR)
        RedisCache.delete(cacheKey)
    }
}
