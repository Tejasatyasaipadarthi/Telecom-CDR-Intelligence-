ThisBuild / scalaVersion := "2.12.18"
ThisBuild / version := "0.1.0"
ThisBuild / organization := "project41"
lazy val root = (project in file(".")).settings(
  name := "cdr-graphx-pregel",
  libraryDependencies ++= Seq(
    "org.apache.spark" %% "spark-core" % "3.5.1" % "provided",
    "org.apache.spark" %% "spark-sql" % "3.5.1" % "provided",
    "org.apache.spark" %% "spark-graphx" % "3.5.1" % "provided"
  )
)
