// Driver for SANSA's AmieSpark rule miner (SANSA ML 0.7.1, Scala 2.11, Spark 2.4).
//
// Run through spark-shell -i (no build step); scripts/sansa_mine.py sets the
// environment and calls it. AmieSpark has no main method: this script follows
// the call sequence of the SANSA 0.7.1 example (KB set-up, Algorithm,
// ruleMining) and writes every mined rule with its measures.
//
// Environment:
//   SANSA_INPUT    comma-separated N-Triples files (read together = pooled graph)
//   SANSA_OUTPUT   output directory (amiespark_rules.tab, amiespark_status.log; names chosen
//                  so that the harness, which reads every *.csv/*.tsv/*.txt there, ignores them)
//   SANSA_MINHC    minimum head coverage           (default 0.01)
//   SANSA_MINCONF  minimum PCA confidence          (default 0.1)
//   SANSA_MAXLEN   maximum number of atoms in rule (default 3)
//   SANSA_PARTS    minimum input partitions        (default 2)

import java.io.{File, PrintWriter}
import net.sansa_stack.ml.spark.mining.amieSpark.{DfLoader, RDFGraphLoader}
import net.sansa_stack.ml.spark.mining.amieSpark.KBObject.KB
import net.sansa_stack.ml.spark.mining.amieSpark.MineRules.Algorithm

val input = sys.env("SANSA_INPUT")
val outDir = new File(sys.env("SANSA_OUTPUT"))
val minHC = sys.env.getOrElse("SANSA_MINHC", "0.01").toDouble
val minConf = sys.env.getOrElse("SANSA_MINCONF", "0.1").toDouble
val maxLen = sys.env.getOrElse("SANSA_MAXLEN", "3").toInt
val parts = sys.env.getOrElse("SANSA_PARTS", "2").toInt
outDir.mkdirs()

def writeStatus(s: String): Unit = {
  val w = new PrintWriter(new File(outDir, "amiespark_status.log")); w.println(s); w.close()
}

val exitCode = try {
  val t0 = System.nanoTime
  val kb = new KB()
  kb.sethdfsPath(new File(outDir, "work").getAbsolutePath)
  kb.setKbSrc(input)
  kb.setKbGraph(RDFGraphLoader.loadFromFile(input, sc, parts))
  kb.setDFTable(DfLoader.loadFromFileDF(input, sc, spark.sqlContext, parts))
  val tLoad = (System.nanoTime - t0) / 1e9

  val algo = new Algorithm(kb, minHC, maxLen, minConf, kb.hdfsPath)
  val rules = algo.ruleMining(sc, spark.sqlContext)
  val tTotal = (System.nanoTime - t0) / 1e9

  val w = new PrintWriter(new File(outDir, "amiespark_rules.tab"))
  w.println("head\tbody\tsupport\tsize_head\thead_coverage\tbody_size\tpca_body_size\tpca_confidence")
  for (r <- rules) {
    val atoms = r.getRule()
    val head = atoms(0).toString.replaceAll("\\s+", " ")
    val body = atoms.drop(1).map(_.toString.replaceAll("\\s+", " ")).mkString(" & ")
    val hc = if (r.sizeHead > 0) r.support / r.sizeHead else -1.0
    // AmieSpark computes no body size for rules with one body atom. For such a
    // (closed) rule the body binds exactly the head's two variables, so its size
    // is the number of facts of the body relation; filled in here for standard
    // confidence only (mining and pruning are AmieSpark's own, unchanged).
    val bodySize =
      if (r.bodySize < 0 && atoms.length == 2) kb.sizeOfRelation(atoms(1).predicate).toDouble
      else r.bodySize
    w.println(s"$head\t$body\t${r.support}\t${r.sizeHead}\t$hc\t$bodySize\t${r.pcaBodySize}\t${r.getPcaConfidence()}")
  }
  w.close()
  writeStatus(f"OK rules=${rules.length} load_s=$tLoad%.3f total_s=$tTotal%.3f")
  0
} catch {
  case e: Throwable =>
    e.printStackTrace()
    writeStatus("FAILED " + e.getClass.getName + ": " + String.valueOf(e.getMessage).take(500))
    1
}
System.exit(exitCode)
