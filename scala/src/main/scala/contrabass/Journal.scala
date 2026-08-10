package contrabass

import cats.effect.{IO, Resource}
import cats.syntax.traverse.toTraverseOps
import cats.syntax.functor.toFunctorOps
import cats.syntax.foldable.toFoldableOps
import fs2.{Stream, text}
import fs2.io.file.{Files, Path, Flags, Flag}
import io.circe.syntax.EncoderOps
import io.circe.parser.{parse as parseJson}
import io.circe.{Json, Encoder, Decoder}

// === Journal (WAL) ===
trait Journal:
  def append(cmd: Command): IO[Unit]
  def readAll: Stream[IO, Command]
  def readFrom(index: Long): Stream[IO, Command]
  def size: IO[Long]
  def truncateBefore(index: Long): IO[Unit]

object FileJournal:
  def open(path: String): IO[FileJournal] = IO {
    val p = Path(path)
    new FileJournal(p)
  }

class FileJournal(path: Path) extends Journal:
  private val flags = Flags(Flag.Write, Flag.Append, Flag.Create)

  def append(cmd: Command): IO[Unit] =
    val line = Command.serialize(cmd) + "\n"
    Stream.emit(line).through(text.utf8.encode).through(Files[IO].writeAll(path, flags)).compile.drain

  def readAll: Stream[IO, Command] =
    Stream.eval(Files[IO].exists(path)).flatMap {
      case false => Stream.empty
      case true =>
        Files[IO].readAll(path)
          .through(text.utf8.decode)
          .through(text.lines)
          .filter(_.nonEmpty)
          .zipWithIndex
          .map((line, _) => Command.deserialize(line))
          .collect { case Some(cmd) => cmd }
    }

  def readFrom(index: Long): Stream[IO, Command] =
    readAll.drop(index)

  def size: IO[Long] =
    readAll.compile.count

  def truncateBefore(index: Long): IO[Unit] =
    for
      all <- readAll.compile.toList
      remaining = all.drop(index.toInt)
      _ <- Files[IO].deleteIfExists(path)
      _ <- remaining.traverse_(cmd => append(cmd))
    yield ()

// === Snapshot Store ===
trait SnapshotStore:
  def save(state: DBState, index: Long): IO[Unit]
  def loadLatest: IO[Option[(DBState, Long)]]

object FileSnapshotStore:
  def open(dir: String): IO[FileSnapshotStore] =
    Files[IO].createDirectories(Path(dir)).as(new FileSnapshotStore(Path(dir)))

class FileSnapshotStore(dir: Path) extends SnapshotStore:
  given Encoder[DBState] = Encoder.instance { state =>
    Json.obj("databases" -> state.databases.map { (dbName, tables) =>
      dbName -> Json.obj(tables.map { (tName, docs) =>
        tName -> Json.obj(docs.map((k, v) => k -> v).toSeq*)
      }.toSeq*)
    }.asJson)
  }

  given Decoder[DBState] = Decoder.instance { cursor =>
    cursor.get[Map[String, Map[String, Map[String, Json]]]]("databases").map(DBState(_))
  }

  def save(state: DBState, index: Long): IO[Unit] =
    val content = Json.obj(
      "index" -> Json.fromLong(index),
      "state" -> state.asJson
    ).noSpaces + "\n"
    val snapPath = dir / s"snapshot-$index.json"
    Files[IO].writeAll(snapPath, Flags(Flag.Write, Flag.Create, Flag.Truncate))
      .apply(Stream.emit(content).through(text.utf8.encode))
      .compile.drain

  def loadLatest: IO[Option[(DBState, Long)]] =
    for
      exists <- Files[IO].exists(dir)
      result <- if !exists then IO.pure(None)
                else
                  Files[IO].list(dir)
                    .filter(_.fileName.toString.startsWith("snapshot-"))
                    .compile.toList
                    .flatMap { files =>
                      if files.isEmpty then IO.pure(None)
                      else
                        val latest = files.maxBy(_.fileName.toString)
                        Files[IO].readAll(latest)
                          .through(text.utf8.decode)
                          .compile.string
                          .map { content =>
                            for
                              json  <- parseJson(content).toOption
                              idx   <- json.hcursor.get[Long]("index").toOption
                              state <- json.hcursor.get[DBState]("state").toOption
                            yield (state, idx)
                          }
                    }
    yield result
