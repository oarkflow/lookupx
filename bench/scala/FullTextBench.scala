package clear.dao

import org.apache.lucene.analysis.standard.StandardAnalyzer
import org.apache.lucene.document.{Document, Field, StringField, TextField}
import org.apache.lucene.index.{DirectoryReader, IndexWriter, IndexWriterConfig}
import org.apache.lucene.search.IndexSearcher
import org.apache.lucene.store.ByteBuffersDirectory

import java.nio.file.{Files, Paths}
import scala.collection.JavaConverters._

/** Benchmark adapter for Clear's production FullTextDao.searchCpt on a shared JSONL fixture.
  * Index documents use the field layout from FullTextDao.indexCpt; database cursor/SQL time
  * is deliberately not included because LookupX consumes the same exported rows directly.
  */
object FullTextBench {
  private val stringField = "\\\"([^\"]+)\\\"\\s*:\\s*\\\"([^\"]*)\\\"".r
  private val intField = "\\\"([^\"]+)\\\"\\s*:\\s*(-?[0-9]+)".r

  case class Query(name: String, field: String, value: String, limit: Int, workItem: Option[Int])
  case class Result(engine: String, rows: Int, index_nanos: Long, index_rows_per_sec: Double,
                    warmup_loops: Int, queries: Seq[QResult])
  case class QResult(name: String, avg_nanos: Long, p50_nanos: Long, p95_nanos: Long,
                     p99_nanos: Long, hits: Int, top_ids: Seq[String], loops: Int)

  def main(args: Array[String]): Unit = {
    val opts = args.sliding(2, 2).collect { case Array(k, v) => k -> v }.toMap
    val dataPath = Paths.get(opts.getOrElse("--data", "benchdata/dataset.jsonl"))
    val queryPath = Paths.get(opts.getOrElse("--queries", "benchdata/queries.jsonl"))
    val loops = opts.getOrElse("--loops", "2000").toInt
    val rows = Files.readAllLines(dataPath).asScala.filter(_.nonEmpty).toVector
    val queries = Files.readAllLines(queryPath).asScala.filter(_.nonEmpty).map(parseQuery).toVector
    val dao = FullTextDao(null, buildIndexes = false)
    val directory = new ByteBuffersDirectory()
    val writer = new IndexWriter(directory, new IndexWriterConfig(new StandardAnalyzer()))

    val indexStart = System.nanoTime()
    rows.foreach { row =>
      val fields = strings(row)
      val code = fields("cpt_code").toUpperCase
      val codeLc = code.toLowerCase
      val desc = fields("client_proc_desc")
      val doc = new Document()
      doc.add(new StringField(dao.CODE_FIELD, code, Field.Store.YES))
      if (codeLc != code) doc.add(new StringField(dao.CODE_LOWERCASE_FIELD, codeLc, Field.Store.NO))
      if (code.contains(".")) doc.add(new StringField(dao.CODE_NO_PERIOD_FIELD, codeLc.filterNot(_ == '.'), Field.Store.NO))
      doc.add(new StringField(dao.DESC_FIELD, s"$code – $desc", Field.Store.YES))
      doc.add(new TextField(dao.FULLTEXT_FIELD, desc, Field.Store.NO))
      doc.add(new StringField(dao.WORKITEM_FIELD, fields("work_item_id"), Field.Store.YES))
      doc.add(new StringField(dao.EFFECTIVE_DATE_FIELD, fields("event_dos"), Field.Store.YES))
      doc.add(new StringField(dao.END_EFFECTIVE_DATE_FIELD, "NULL", Field.Store.YES))
      doc.add(new StringField(dao.PATIENT_STATUS_UID, fields("patient_status"), Field.Store.YES))
      doc.add(new StringField(dao.CHARGE_TYPE, "CPT", Field.Store.YES))
      writer.addDocument(doc)
    }
    writer.close()
    val indexNanos = System.nanoTime() - indexStart
    val searcher = new IndexSearcher(DirectoryReader.open(directory))

    val measured = queries.map { q =>
      val resultFn = () => runQuery(dao, searcher, q)
      (0 until 100).foreach(_ => resultFn())
      val samples = new Array[Long](loops)
      var found = List.empty[String]
      (0 until loops).foreach { i =>
        val start = System.nanoTime()
        found = resultFn()
        samples(i) = System.nanoTime() - start
      }
      val sorted = samples.sorted
      def percentile(p: Double): Long = sorted(math.min(sorted.length - 1, math.floor((sorted.length - 1) * p).toInt))
      QResult(q.name, samples.sum / loops, percentile(.50), percentile(.95), percentile(.99), found.size, found, loops)
    }
    val out = Result("clear-scala-fulltext", rows.size, indexNanos,
      rows.size / (indexNanos / 1e9), 100, measured)
    val queryJson = measured.map { q =>
      val ids = q.top_ids.map(id => "\"" + id + "\"").mkString(",")
      s"""{"name":"${q.name}","avg_nanos":${q.avg_nanos},"p50_nanos":${q.p50_nanos},"p95_nanos":${q.p95_nanos},"p99_nanos":${q.p99_nanos},"hits":${q.hits},"top_ids":[$ids],"loops":${q.loops}}"""
    }.mkString(",")
    println(s"""{"engine":"${out.engine}","rows":${out.rows},"index_nanos":${out.index_nanos},"index_rows_per_sec":${out.index_rows_per_sec},"warmup_loops":${out.warmup_loops},"queries":[$queryJson]}""")
    searcher.getIndexReader.close()
    directory.close()
  }

  private def parseQuery(line: String): Query = {
    val fields = strings(line)
    val numbers = intField.findAllMatchIn(line).map(m => m.group(1) -> m.group(2).toInt).toMap
    val wi = fields.get("work_item_id").map(_.toInt)
    Query(fields("name"), fields.getOrElse("field", ""), fields.getOrElse("value", ""),
      numbers.get("limit").filter(_ > 0).getOrElse(100), wi)
  }

  private def strings(json: String): Map[String, String] =
    stringField.findAllMatchIn(json).map(m => m.group(1) -> m.group(2)).toMap

  private def runQuery(dao: FullTextDao, searcher: IndexSearcher, q: Query): List[String] = {
    // Mirrors the actual code path: exact, code-prefix, and analyzed description-prefix
    // lookups, with each stage capped at maxResults and then deduplicated by LookupItemCpt.
    val found = dao.searchCpt(searcher, q.workItem, List(q.value), q.limit)
    found.map(item => s"${item.value}:${item.work_item_uid}")
  }
}
