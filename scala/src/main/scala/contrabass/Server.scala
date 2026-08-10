package contrabass

import cats.effect.{IO, IOApp, Ref, Resource}
import cats.syntax.flatMap.toFlatMapOps
import cats.syntax.functor.toFunctorOps
import com.comcast.ip4s.{host, port}
import io.circe.Json
import io.circe.syntax.EncoderOps
import io.circe.parser.{parse as parseJson}
import org.http4s.{HttpRoutes, Request, Response}
import org.http4s.circe.{jsonEncoder, jsonOf, CirceEntityDecoder, CirceEntityCodec}
import org.http4s.circe.CirceEntityDecoder.circeEntityDecoder
import org.http4s.dsl.io.{given, _}
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.server.Router

object Server extends IOApp.Simple:

  case class AppState(
    dbState: DBState,
    logIndex: Long,
    lastSnapshotIndex: Long
  )

  val SnapshotThreshold = 1000L

  def run: IO[Unit] =
    for
      // Init persistence
      journal   <- FileJournal.open("data/journal.log")
      snapStore <- FileSnapshotStore.open("data/snapshots")

      // Recovery: snapshot + journal replay
      snapOpt   <- snapStore.loadLatest
      (base, snapIdx) = snapOpt.getOrElse((DBState(), 0L))
      _         <- IO.println(s"Recovered snapshot at index $snapIdx")

      remaining <- journal.readFrom(snapIdx).compile.toList
      recovered = remaining.foldLeft(base)(StateMachine.applyForce)
      totalIdx  = snapIdx + remaining.length
      _         <- IO.println(s"Replayed ${remaining.length} journal entries. Total index: $totalIdx")

      // Mutable state ref (atomic)
      stateRef  <- Ref.of[IO, AppState](AppState(recovered, totalIdx, snapIdx))

      // Build routes
      routes = httpRoutes(stateRef, journal, snapStore)

      // Start server
      _ <- IO.println(s"Contrabass Scala listening on http://localhost:8080")
      _ <- EmberServerBuilder.default[IO]
             .withHost(host"0.0.0.0")
             .withPort(port"8080")
             .withHttpApp(Router("/" -> routes).orNotFound)
             .build
             .useForever
    yield ()

  def httpRoutes(
    stateRef: Ref[IO, AppState],
    journal: Journal,
    snapStore: SnapshotStore
  ): HttpRoutes[IO] = HttpRoutes.of[IO] {

    // --- Status ---
    case GET -> Root / "status" =>
      stateRef.get.flatMap { app =>
        Ok(Json.obj(
          "log_index" -> Json.fromLong(app.logIndex),
          "databases" -> Json.fromInt(app.dbState.databases.size),
          "last_snapshot" -> Json.fromLong(app.lastSnapshotIndex)
        ))
      }

    // --- Journal ---
    case GET -> Root / "journal" =>
      journal.readAll.compile.toList.flatMap { cmds =>
        Ok(Json.arr(cmds.zipWithIndex.map { (cmd, i) =>
          Json.obj("index" -> Json.fromInt(i + 1), "command" -> Json.fromString(Command.serialize(cmd)))
        }*))
      }

    // --- Create DB ---
    case POST -> Root / "db" / db =>
      propose(stateRef, journal, snapStore, Command.CreateDB(db))

    // --- Drop DB ---
    case DELETE -> Root / "db" / db =>
      propose(stateRef, journal, snapStore, Command.DropDB(db))

    // --- List DBs ---
    case GET -> Root / "db" =>
      stateRef.get.flatMap(app => Ok(app.dbState.listDatabases.asJson))

    // --- Create Table ---
    case POST -> Root / "db" / db / table =>
      propose(stateRef, journal, snapStore, Command.CreateTable(db, table))

    // --- Drop Table ---
    case DELETE -> Root / "db" / db / table =>
      propose(stateRef, journal, snapStore, Command.DropTable(db, table))

    // --- List Tables ---
    case GET -> Root / "db" / db =>
      stateRef.get.flatMap(app => Ok(app.dbState.listTables(db).asJson))

    // --- Put Document ---
    case req @ PUT -> Root / "db" / db / table / key =>
      req.as[Json].flatMap { value =>
        propose(stateRef, journal, snapStore, Command.Put(db, table, key, value))
      }

    // --- Get Document ---
    case GET -> Root / "db" / db / table / key =>
      stateRef.get.flatMap { app =>
        app.dbState.getDoc(db, table, key) match
          case Some(v) => Ok(v)
          case None    => NotFound(Json.obj("error" -> Json.fromString("not found")))
      }

    // --- Delete Document ---
    case DELETE -> Root / "db" / db / table / key =>
      propose(stateRef, journal, snapStore, Command.Delete(db, table, key))

    // --- List Keys ---
    case GET -> Root / "db" / db / table =>
      stateRef.get.flatMap(app => Ok(app.dbState.listKeys(db, table).asJson))
  }

  private def propose(
    stateRef: Ref[IO, AppState],
    journal: Journal,
    snapStore: SnapshotStore,
    cmd: Command
  ): IO[Response[IO]] =
    for
      _ <- journal.append(cmd)
      result <- stateRef.modify { app =>
        StateMachine.apply(app.dbState, cmd) match
          case StateMachine.Success(newState) =>
            val newIdx = app.logIndex + 1
            val newApp = app.copy(dbState = newState, logIndex = newIdx)
            (newApp, Right(newApp))
          case StateMachine.Error(msg, _) =>
            (app, Left(msg))
      }
      resp <- result match
        case Right(app) =>
          // Maybe snapshot
          maybeSnapshot(stateRef, snapStore, app) *>
          Ok(Json.obj("ok" -> Json.fromBoolean(true), "index" -> Json.fromLong(app.logIndex)))
        case Left(err) =>
          BadRequest(Json.obj("error" -> Json.fromString(err)))
    yield resp

  private def maybeSnapshot(
    stateRef: Ref[IO, AppState],
    snapStore: SnapshotStore,
    app: AppState
  ): IO[Unit] =
    IO.whenA(app.logIndex - app.lastSnapshotIndex >= SnapshotThreshold) {
      snapStore.save(app.dbState, app.logIndex) *>
      stateRef.update(_.copy(lastSnapshotIndex = app.logIndex)) *>
      IO.println(s"[snapshot] Created at index ${app.logIndex}")
    }
