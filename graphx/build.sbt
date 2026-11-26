// Optionnel : empaqueter le code GraphX en jar (sinon : scripts/run_graphx.sh via spark-shell)
name := "sahlpay-graphx"
version := "1.0"
scalaVersion := "2.12.18"   // Spark 3.5.3 est compilé en Scala 2.12

val sparkVersion = "3.5.3"
libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core"   % sparkVersion % "provided",
  "org.apache.spark" %% "spark-sql"    % sparkVersion % "provided",
  "org.apache.spark" %% "spark-graphx" % sparkVersion % "provided"
)
