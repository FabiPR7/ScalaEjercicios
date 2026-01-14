import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

import scala.collection.mutable.ArrayBuffer

object parte3 extends App {

  val funciones = new Funciones()
  val spark = funciones.sparkSession()
  val pokemon_tcg = funciones.leerArchivo("pokemon_tcg.csv", spark)
  val pokemon_updated = funciones.leerArchivo("pokemon_updated.csv", spark)
  //  val filasColumnasContadas =
  //    "TCG Columnas: "+pokemon_tcg.columns.length + ", TCG filas: "+pokemon_tcg.count() +
  //      ", UPDATE Columnas: "+pokemon_updated.columns.length +
  //      ", UPDATE  filas: "+pokemon_updated.count()
  //  println(filasColumnasContadas)
  //
//    val columnasConNulos = ArrayBuffer[String]()
//
//        pokemon_tcg.columns.foreach(columna => {
//        pokemon_tcg.select(col(s"${columna}")).collect().foreach(valor => {
//          if (valor.isNullAt(0) && !columnasConNulos.contains(columna)){
//            columnasConNulos += columna
//          }
//        })
//    })
//  columnasConNulos.foreach(println)
//  val columnasConMultiValor = pokemon_tcg.schema.fields.filter(valor =>
//    valor.dataType.isInstanceOf[ArrayType]
//      || valor.dataType.isInstanceOf[StructType]
//      || valor.dataType.isInstanceOf[MapType]
//  )
//
//  columnasConMultiValor.foreach(println)
  pokemon_updated.show()
  pokemon_tcg.show()

pokemon_tcg.printSchema()
  val pokemonesUpdatedNormalizados = pokemon_updated.withColumn(
    "pokemon_normalizado", regexp_replace(lower(col("Name")), "[^a-z0-9]", "")
  )

  val pokemonesTCGNormalizados = pokemon_tcg.withColumn(
    "pokemon_normalizado", regexp_replace(lower(col("name")), "[^a-z0-9]", "")
  )


//  val duplicados = pokemon_tcg.groupBy("Name").count().filter(col("count") > 1)
//  duplicados.show()
//
//  def convertirNumericos(dataFrame: DataFrame, columna: String): DataFrame = {
//    dataFrame.withColumn(columna
//      , regexp_replace(col(columna), "[^0-9.]", "").cast("long"))
//  }
//  val pokemonesNumericos = convertirNumericos(pokemon_updated, "Attack")
//  pokemonesNumericos.printSchema()

 val tcgRenombrado = pokemonesTCGNormalizados.withColumnRenamed("name", "tcg_name")
  val updatedRenombrado = pokemonesUpdatedNormalizados.withColumnRenamed("name", "updated_name")

  val pokemonesNormalizadosJOin =
    updatedRenombrado.join(tcgRenombrado
    , updatedRenombrado("pokemon_normalizado") ===
        tcgRenombrado("pokemon_normalizado"),
  "inner")
//  pokemonesNormalizadosJOin.show()

//  val pokemonesSinCartasJOin =
//    pokemonesUpdatedNormalizados.join(pokemonesTCGNormalizados
//      , pokemonesUpdatedNormalizados("pokemon_normalizado") ===
//        pokemonesTCGNormalizados("pokemon_normalizado"),
//      "left").filter(pokemonesTCGNormalizados("Name").isNull)
//
//
//  pokemonesSinCartasJOin.show()

//  val cartasSinPokemonesJOin =
//    pokemonesUpdatedNormalizados.join(pokemonesTCGNormalizados
//      , pokemonesUpdatedNormalizados("pokemon_normalizado") ===
//        pokemonesTCGNormalizados("pokemon_normalizado"),
//      "right").filter(pokemonesUpdatedNormalizados("Name").isNull)
//
//
//  cartasSinPokemonesJOin.show()

  val relacionesResolvidas = pokemonesNormalizadosJOin
    .groupBy(updatedRenombrado("pokemon_normalizado"),updatedRenombrado( "updated_name"))
    .agg(count("tcg_name").alias("Cartas Existentes"),
      collect_list("tcg_name").alias("Lista_cartas"),
      collect_list("set").alias("Sets_cartas"))
//relacionesResolvidas.show()
//
//  val top1Speed = pokemon_updated.orderBy(col("Speed").desc).limit(1)
//  top1Speed.show()

  def comparacionCol(columna : String, df : DataFrame): DataFrame = {
    df
      .groupBy(columna)
      .agg(
        count("pokemon_normalizado").alias("num_pokemon"),
        avg("Attack").alias("promedio_ataque"),
        avg("Defense").alias("promedio_defensa"),
        avg("Speed").alias("promedio_velocidad")
      )
      .orderBy(col(columna).desc)
  }

//  val comparacionLeg = comparacionCol("Legendary")
//  comparacionLeg.show()

//  val comparacionGeneration  =comparacionCol("Generation")
//  comparacionGeneration.show()

//  val dfConTiposUnidos = pokemonesUpdatedNormalizados.
//    withColumn("type", explode(array(col("Type 1"),col("Type 2")))).
//    filter(col("type").isNotNull)
//  val comparacionType =comparacionCol("type", dfConTiposUnidos)
//
//  comparacionType.show()


//  val statsNumericos = updatedRenombrado
//    .withColumn("Attack_n", col("Attack").cast("double"))
//    .withColumn("Defense_n", col("Defense").cast("double"))
//    .withColumn("Speed_n", col("Speed").cast("double"))
//    .withColumn("HP_n", col("HP").cast("double"))
//
//  val balanceados = statsNumericos
//    .withColumn("media", (col("Attack_n") + col("Defense_n") + col("Speed_n") + col("HP_n")) / 4)
//    .withColumn("varianza", (
//        pow(col("Attack_n") - col("media"), 2) +
//          pow(col("Defense_n") - col("media"), 2) +
//          pow(col("Speed_n") - col("media"), 2) +
//          pow(col("HP_n") - col("media"), 2)
//        ) / 4
//    ).orderBy(col("varianza").asc).select("updated_name", "varianza")
//
//  balanceados.show()

//val pokemonConMasCartas =
//  relacionesResolvidas.orderBy(col("Cartas Existentes").desc).limit(1)
//  pokemonConMasCartas.show()

//
//  val tcgRareza = pokemon_tcg
//    .withColumn("rarity_str", col("rarity").cast("string"))
//    .withColumn(
//      "rarity_clean",
//      regexp_replace(col("rarity_str"), "\\[|\\]|\\{|\\}|\'|\"|name:|name|:", "")
//    )
//
//  val tcgRarezaFinal = tcgRareza
//    .groupBy("rarity_clean")
//    .count()
//    .orderBy(col("count").desc)
//
//tcgRarezaFinal.show()

//  val ataquesContados = pokemonesTCGNormalizados
//    .withColumn("attacks_str", col("attacks").cast("string"))
//    .withColumn("num_attacks", when(col("attacks_str").isNull || length(trim(col("attacks_str"))) === 0, 0)
//        .otherwise(size(split(col("attacks_str"), ",")))
//    )
//  ataquesContados.groupBy("pokemon_normalizado").agg(max("num_attacks").alias("max_attacks"))
//    .orderBy(col("max_attacks").desc).show()

//  val ataquesSinDanio = ataquesContados
//    .filter(!col("attacks_str").rlike("[0-9]"))

  /////ataquesSinDanio.show(10)

//  pokemonesTCGNormalizados.filter(col("attacks").isNull).show()




  val ataquesDF = pokemonesTCGNormalizados
    .withColumn("attacks_str", col("attacks").cast("string"))
    .withColumn("attack_exploded", explode(split(col("attacks_str"), ",")))
    .withColumn("damage_num",
      regexp_replace(col("attack_exploded"), "[^0-9]", "").cast("int")
    )

  val rarityDamage = ataquesDF
    .withColumn("rarity_clean", trim(regexp_replace(col("rarity").cast("string"), "\\[|\\]|\\{|\\}|\'|\"|name:|name|:", "")))
    .groupBy("rarity_clean")
    .agg(avg("damage_num").alias("avg_damage"))
    .orderBy(col("avg_damage").desc)

  ataquesDF.select("pokemon_normalizado", "attack_exploded", "damage_num").show()

  val ataqueMaxPokemon = ataquesDF
    .groupBy("pokemon_normalizado")
    .agg(avg("damage_num").alias("damage_avg"))

  //ataqueMaxPokemon.show()




  val danoMaxTipo = ataquesDF
    .join(pokemonesUpdatedNormalizados.select("pokemon_normalizado","Type 1","Type 2"), "pokemon_normalizado")
    .withColumn("type", explode(array(col("Type 1"), col("Type 2"))))
    .groupBy("type")
    .agg(max("damage_num").alias("max_damage"))
    .orderBy(col("max_damage").desc)

  danoMaxTipo.show()

}