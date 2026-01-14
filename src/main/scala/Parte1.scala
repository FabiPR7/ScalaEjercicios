import org.apache.spark.sql.{Column, DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.log4j.{Level, Logger}
import java.io.FileNotFoundException
import java.nio.file.{Files, Paths}


object Main extends App {
  val funciones = new Funciones()
  val spark1 = funciones.sparkSession()

  val dfConciertos = funciones.leerArchivo("conciertos.csv", spark1)
  dfConciertos.show()

  val filtrado = funciones.filtrar(dfConciertos, col("shows") < 45)
  filtrado.show()

  //funciones.guardarArchivoCSV(filtrado, "Conciertos filtrados por shows")
  funciones.guardarArchivoParquet(filtrado, "Conciertos filtrado por shows 2 Parquet")


}

class Funciones {
val lg = Logger.getLogger(getClass.getName)


  def sparkSession(): SparkSession = {
    SparkSession.builder().appName("Spark Ejemplo").master("local[*]").getOrCreate()
  }

  def leerArchivo(archivo: String, sparkS: SparkSession): DataFrame = {
    try{
      val rutaCompleta = getClass.getResource(s"/$archivo").getPath
      val dfArchivo = sparkS.read.option("header", "true").csv(rutaCompleta)
     return dfArchivo
    }
    catch{
      case e : Exception =>
        lg.error("Error de en leerArchivo", new FileNotFoundException("Archivo no encontrado"))
    }
   return null
  }

  def filtrar(df : DataFrame, condicion : Column): DataFrame = {
    return  df.filter(condicion)
  }

  def guardarArchivoCSV(df : DataFrame, nombreArchivo : String): Unit = {
    val ruta = Paths.get("/home/vboxuser/outputs" )
    if (!Files.exists(ruta)) {
      Files.createDirectories(ruta)
    }
    df.write.option("header", "true").csv(s"/home/vboxuser/outputs/${nombreArchivo}.csv")
  }

  def guardarArchivoParquet(df : DataFrame, nombreArchivo : String): Unit = {
    val ruta = Paths.get("/home/vboxuser/outputs" )
    if (!Files.exists(ruta)) {
      Files.createDirectories(ruta)
    }
    df.write.option("header", "true").parquet(s"/home/vboxuser/outputs/${nombreArchivo}.parquet")
  }


}

