name := "spark-reddit-processor"

version := "0.1"

scalaVersion := "2.13.16"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % "4.0.1",
  "org.apache.spark" %% "spark-sql"  % "4.0.1",
  "org.apache.hadoop" % "hadoop-client" % "3.3.6"
)

// Compile settings
Compile / mainClass := Some("com.example.SparkRedditProcessor")
