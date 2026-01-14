import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

import java.text.Normalizer

object main extends App {
val  funciones = new Funciones()

  val spark = funciones.sparkSession()
  val ruta = getClass.getResource("/conciertos.csv").getPath
  val dfConciertos = funciones.leerArchivo("conciertos.csv", spark)

  val limpiarTexto = udf((s: String) => {
    if (s != null) {
      Normalizer.normalize(s, Normalizer.Form.NFD)
        .replaceAll("\\p{InCombiningDiacriticalMarks}+", "")
        .replaceAll("[\\p{Punct}]", "")
        .replaceAll("\\s+", " ")
        .trim
    } else {
      ""
    }
  })

  val dfLimpio = dfConciertos.columns.foldLeft(dfConciertos) { (tempDF, colName) =>
    if (tempDF.schema(colName).dataType == StringType) {
      tempDF.withColumn(s"`$colName`", limpiarTexto(col(s"`$colName`")))
    } else {
      tempDF
    }
  }

  dfLimpio.show()


  val dfLimpioSinCorchetes = dfConciertos.withColumn(
    "All Time Peak",
    regexp_extract(col("All Time Peak"), "(\\d+)", 1)
  )

  dfLimpioSinCorchetes.show()

  val adjustedRenombrado =
    dfConciertos.withColumnRenamed("Adjusted gross (in 2022 dollars)", "Ajusted gross")
  adjustedRenombrado.show()
  dfConciertos.columns.foreach(println)
  dfConciertos.printSchema()

  val dfConDiff = dfConciertos.withColumn(
    "Diff gross",
    regexp_replace(col("Adjusted gross (in 2022 dollars)"), "[^0-9.]", "").cast("long")
      - regexp_replace(col("Actual gross"), "[^0-9.]", "").cast("long")
  )

  dfConDiff.show()

  val agrupadoArtist = Window.partitionBy("Artist")

  val dfFinalSumaTotalActualGross = dfConciertos.withColumn(
    "Total actual gross",
    sum(
      regexp_replace(col("Actual gross"), "[^0-9.]", "").cast("long")
    ).over(agrupadoArtist)
  )
  val dftotalDesc = dfFinalSumaTotalActualGross.orderBy(col("Total actual gross").desc)
  dftotalDesc.show()

  val dfOrdenadoRank = dfConciertos.orderBy(col("Rank").asc)
  dfOrdenadoRank.show()
}
