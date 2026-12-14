package managers

import java.util

import org.junit.runner.RunWith
import org.specs2.mutable.Specification
import org.specs2.runner.JUnitRunner

import scala.collection.JavaConverters._

@RunWith(classOf[JUnitRunner])
class SearchManagerTopnSpec extends Specification {

    private def topn(result: util.Map[String, AnyRef]): util.List[util.Map[String, AnyRef]] = {
        val method = classOf[SearchManager].getDeclaredMethod("getTopNResult", classOf[util.Map[String, AnyRef]])
        method.setAccessible(true)
        method.invoke(new SearchManager(), result).asInstanceOf[util.List[util.Map[String, AnyRef]]]
    }

    "SearchManager topn" should {
        "list every returned content identifier" in {
            val contents = (1 to 10).map(i => Map[String, AnyRef]("identifier" -> s"do_$i", "name" -> s"n$i").asJava).asJava
            val result = new util.HashMap[String, AnyRef]()
            result.put("results", contents)

            val identifiers = topn(result).asScala.map(_.get("identifier"))

            identifiers must equalTo((1 to 10).map(i => s"do_$i"))
        }

        "be empty when there are no results" in {
            topn(new util.HashMap[String, AnyRef]()).isEmpty must beTrue
        }
    }
}
