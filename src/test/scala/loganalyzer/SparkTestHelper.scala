package loganalyzer

import org.apache.spark.sql.SparkSession
import org.scalatest.{BeforeAndAfterAll, Suite}

// Shared trait that provides a SparkSession to any Spec that mixes it in.
// Eliminates the copy-pasted beforeAll/afterAll boilerplate from each test file.
//
// Python equivalent: a conftest.py fixture with scope="module"
//   @pytest.fixture(scope="module")
//   def spark():
//       session = SparkSession.builder...getOrCreate()
//       yield session
//       session.stop()
//
// Scala note: `self: Suite =>` is a self-type annotation — it declares that this
// trait can only be mixed into a class that also extends Suite (a ScalaTest type).
// This gives us access to Suite's methods without inheriting from it directly.
trait SparkTestHelper extends BeforeAndAfterAll { self: Suite =>

  var spark: SparkSession = _

  override def beforeAll(): Unit = {
    super.beforeAll() // always call super in stacked traits — order matters
    spark = SparkSession.builder()
      .appName(s"${getClass.getSimpleName}")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }

  override def afterAll(): Unit = {
    if (spark != null) spark.stop()
    super.afterAll()
  }
}
