package contrabass

import io.circe.Json
import io.circe.syntax.EncoderOps
import io.circe.parser.parse as parseJson

// === Command ADT ===
enum Command:
  case CreateDB(db: String)
  case DropDB(db: String)
  case CreateTable(db: String, table: String)
  case DropTable(db: String, table: String)
  case Put(db: String, table: String, key: String, value: Json)
  case Delete(db: String, table: String, key: String)

object Command:
  def serialize(cmd: Command): String = cmd match
    case CreateDB(db)             => s"""{"op":"create_db","db":"$db"}"""
    case DropDB(db)               => s"""{"op":"drop_db","db":"$db"}"""
    case CreateTable(db, t)       => s"""{"op":"create_table","db":"$db","table":"$t"}"""
    case DropTable(db, t)         => s"""{"op":"drop_table","db":"$db","table":"$t"}"""
    case Put(db, t, k, v)         => s"""{"op":"put","db":"$db","table":"$t","key":"$k","value":${v.noSpaces}}"""
    case Delete(db, t, k)         => s"""{"op":"delete","db":"$db","table":"$t","key":"$k"}"""

  def deserialize(s: String): Option[Command] =
    parseJson(s).toOption.flatMap { json =>
      val c = json.hcursor
      c.get[String]("op").toOption.flatMap {
        case "create_db"    => c.get[String]("db").toOption.map(CreateDB(_))
        case "drop_db"      => c.get[String]("db").toOption.map(DropDB(_))
        case "create_table" => for { db <- c.get[String]("db").toOption; t <- c.get[String]("table").toOption } yield CreateTable(db, t)
        case "drop_table"   => for { db <- c.get[String]("db").toOption; t <- c.get[String]("table").toOption } yield DropTable(db, t)
        case "put"          => for { db <- c.get[String]("db").toOption; t <- c.get[String]("table").toOption; k <- c.get[String]("key").toOption; v <- c.get[Json]("value").toOption } yield Put(db, t, k, v)
        case "delete"       => for { db <- c.get[String]("db").toOption; t <- c.get[String]("table").toOption; k <- c.get[String]("key").toOption } yield Delete(db, t, k)
        case _              => None
      }
    }

// === Immutable State ===
case class DBState(
  databases: Map[String, Map[String, Map[String, Json]]] = Map.empty
):
  def getDoc(db: String, table: String, key: String): Option[Json] =
    databases.get(db).flatMap(_.get(table)).flatMap(_.get(key))

  def listDatabases: List[String] = databases.keys.toList.sorted
  def listTables(db: String): List[String] = databases.get(db).map(_.keys.toList.sorted).getOrElse(Nil)
  def listKeys(db: String, table: String): List[String] =
    databases.get(db).flatMap(_.get(table)).map(_.keys.toList.sorted).getOrElse(Nil)

// === Pure State Machine ===
object StateMachine:
  sealed trait ApplyResult
  case class Success(state: DBState) extends ApplyResult
  case class Error(msg: String, state: DBState) extends ApplyResult

  def apply(state: DBState, cmd: Command): ApplyResult = cmd match
    case Command.CreateDB(db) =>
      if state.databases.contains(db) then Error(s"database '$db' already exists", state)
      else Success(state.copy(databases = state.databases + (db -> Map.empty)))

    case Command.DropDB(db) =>
      if !state.databases.contains(db) then Error(s"database '$db' not found", state)
      else Success(state.copy(databases = state.databases - db))

    case Command.CreateTable(db, table) =>
      state.databases.get(db) match
        case None => Error(s"database '$db' not found", state)
        case Some(tables) =>
          if tables.contains(table) then Error(s"table '$table' already exists", state)
          else Success(state.copy(databases = state.databases + (db -> (tables + (table -> Map.empty)))))

    case Command.DropTable(db, table) =>
      state.databases.get(db) match
        case None => Error(s"database '$db' not found", state)
        case Some(tables) =>
          if !tables.contains(table) then Error(s"table '$table' not found", state)
          else Success(state.copy(databases = state.databases + (db -> (tables - table))))

    case Command.Put(db, table, key, value) =>
      state.databases.get(db).flatMap(_.get(table)) match
        case None => Error(s"table '$db/$table' not found", state)
        case Some(docs) =>
          val newDocs = docs + (key -> value)
          val newTables = state.databases(db) + (table -> newDocs)
          Success(state.copy(databases = state.databases + (db -> newTables)))

    case Command.Delete(db, table, key) =>
      state.databases.get(db).flatMap(_.get(table)) match
        case None => Error(s"table '$db/$table' not found", state)
        case Some(docs) =>
          val newDocs = docs - key
          val newTables = state.databases(db) + (table -> newDocs)
          Success(state.copy(databases = state.databases + (db -> newTables)))

  /** Convenience: apply ignoring errors (for fold/replay) */
  def applyForce(state: DBState, cmd: Command): DBState =
    apply(state, cmd) match
      case Success(s) => s
      case Error(_, s) => s

  /** Rebuild from command list */
  def rebuild(commands: List[Command]): DBState =
    commands.foldLeft(DBState())(applyForce)
