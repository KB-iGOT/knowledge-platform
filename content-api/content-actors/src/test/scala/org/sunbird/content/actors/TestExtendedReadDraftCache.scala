package org.sunbird.content.actors

import java.util

import akka.actor.Props
import org.scalamock.scalatest.MockFactory
import org.sunbird.cache.impl.RedisCache
import org.sunbird.cloudstore.StorageService
import org.sunbird.common.dto.Request
import org.sunbird.common.exception.ResponseCode
import org.sunbird.graph.dac.model.Node
import org.sunbird.graph.{GraphService, OntologyEngineContext}

import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.Future

/** A mode=edit extended read returns the draft and must never read or write the published cache entry. */
class TestExtendedReadDraftCache extends BaseSpec with MockFactory {

    private val contentId = "do_ext_draft_cache"
    private val cacheKey = "extended_read_content_" + contentId

    private def course(name: String, status: String): Node = getNode("Content", Some(new util.HashMap[String, AnyRef]() {
        {
            put("identifier", contentId)
            put("name", name)
            put("courseCategory", "Moderated Course")
            put("visibility", "Default")
            put("status", status)
        }
    }))

    private def extendedReadRequest(mode: Option[String]): Request = {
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
        mode.foreach(m => request.getRequest.put("mode", m))
        request.setOperation("extendedReadContent")
        request
    }

    private def graphReturning(node: Node, times: Int)(implicit oec: OntologyEngineContext): Unit = {
        val graphDB = mock[GraphService]
        (oec.graphService _).expects().returns(graphDB).anyNumberOfTimes()
        (graphDB.getNodeByUniqueId(_: String, _: String, _: Boolean, _: Request)).expects(*, *, *, *).returns(Future(node)).repeated(times)
    }

    private def contentName(response: org.sunbird.common.dto.Response): AnyRef =
        response.getResult.get("content").asInstanceOf[util.Map[String, AnyRef]].get("name")

    "ExtendedContentActor" should "not store a mode=edit (draft) read in the cache" in {
        RedisCache.delete(cacheKey)
        implicit val oec: OntologyEngineContext = mock[OntologyEngineContext]
        implicit val ss: StorageService = mock[StorageService]
        graphReturning(course("Draft title", "Draft"), 1)
        val response = callActor(extendedReadRequest(Some("edit")), Props(new ExtendedContentActor()))
        assert(response.getResponseCode == ResponseCode.OK)
        assert(contentName(response) == "Draft title")
        assert(RedisCache.get(cacheKey) == null || RedisCache.get(cacheKey).isEmpty)
    }

    it should "read the draft for mode=edit even when the published read is cached, and leave the cached entry as it was" in {
        RedisCache.delete(cacheKey)
        implicit val oec: OntologyEngineContext = mock[OntologyEngineContext]
        implicit val ss: StorageService = mock[StorageService]
        graphReturning(course("Published title", "Live"), 1)
        val published = callActor(extendedReadRequest(None), Props(new ExtendedContentActor()))
        assert(contentName(published) == "Published title")
        val cachedBefore = RedisCache.get(cacheKey)
        assert(cachedBefore != null && cachedBefore.contains("Published title"))

        val oec2: OntologyEngineContext = mock[OntologyEngineContext]
        graphReturning(course("Draft title", "Draft"), 1)(oec2)
        val draft = callActor(extendedReadRequest(Some("edit")), Props(new ExtendedContentActor()(oec2, ss)))
        assert(contentName(draft) == "Draft title")
        assert(RedisCache.get(cacheKey) == cachedBefore)

        val again = callActor(extendedReadRequest(Some("read")), Props(new ExtendedContentActor()(oec2, ss)))
        assert(contentName(again) == "Published title")
        RedisCache.delete(cacheKey)
    }
}
