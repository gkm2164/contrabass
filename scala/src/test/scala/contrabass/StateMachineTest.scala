package contrabass

import munit.FunSuite
import io.circe.Json

class StateMachineTest extends FunSuite:

  test("rebuild from empty"):
    val state = StateMachine.rebuild(Nil)
    assertEquals(state.databases, Map.empty)

  test("create database"):
    val state = StateMachine.rebuild(List(Command.CreateDB("mydb")))
    assertEquals(state.listDatabases, List("mydb"))

  test("create table"):
    val state = StateMachine.rebuild(List(
      Command.CreateDB("mydb"),
      Command.CreateTable("mydb", "users")
    ))
    assertEquals(state.listTables("mydb"), List("users"))

  test("put and get"):
    val state = StateMachine.rebuild(List(
      Command.CreateDB("app"),
      Command.CreateTable("app", "posts"),
      Command.Put("app", "posts", "hello", Json.obj("title" -> Json.fromString("Hello World")))
    ))
    assertEquals(
      state.getDoc("app", "posts", "hello"),
      Some(Json.obj("title" -> Json.fromString("Hello World")))
    )

  test("delete"):
    val state = StateMachine.rebuild(List(
      Command.CreateDB("app"),
      Command.CreateTable("app", "posts"),
      Command.Put("app", "posts", "hello", Json.obj("x" -> Json.fromInt(1))),
      Command.Delete("app", "posts", "hello")
    ))
    assertEquals(state.getDoc("app", "posts", "hello"), None)

  test("error on duplicate db"):
    val result = StateMachine.apply(
      DBState(databases = Map("mydb" -> Map.empty)),
      Command.CreateDB("mydb")
    )
    assert(result.isInstanceOf[StateMachine.Error])

  test("put to nonexistent table returns error"):
    val result = StateMachine.apply(DBState(), Command.Put("x", "y", "z", Json.Null))
    assert(result.isInstanceOf[StateMachine.Error])

  test("command serialization roundtrip"):
    val cmds = List(
      Command.CreateDB("db1"),
      Command.CreateTable("db1", "t1"),
      Command.Put("db1", "t1", "k1", Json.obj("n" -> Json.fromInt(42))),
      Command.Delete("db1", "t1", "k1"),
      Command.DropTable("db1", "t1"),
      Command.DropDB("db1")
    )
    cmds.foreach { cmd =>
      val serialized = Command.serialize(cmd)
      val deserialized = Command.deserialize(serialized)
      assertEquals(deserialized, Some(cmd), s"Failed roundtrip for: $cmd -> $serialized")
    }

  test("rebuild is deterministic"):
    val cmds = List(
      Command.CreateDB("shop"),
      Command.CreateTable("shop", "products"),
      Command.Put("shop", "products", "a", Json.obj("price" -> Json.fromInt(10))),
      Command.Put("shop", "products", "b", Json.obj("price" -> Json.fromInt(20))),
      Command.Put("shop", "products", "a", Json.obj("price" -> Json.fromInt(15))),
      Command.Delete("shop", "products", "b")
    )
    val s1 = StateMachine.rebuild(cmds)
    val s2 = StateMachine.rebuild(cmds)
    assertEquals(s1, s2)
    assertEquals(s1.getDoc("shop", "products", "a"), Some(Json.obj("price" -> Json.fromInt(15))))
    assertEquals(s1.getDoc("shop", "products", "b"), None)

  test("rebuild 10000 commands (performance)"):
    val cmds =
      Command.CreateDB("perf") ::
      Command.CreateTable("perf", "items") ::
      (0 until 10000).map(i => Command.Put("perf", "items", s"key-$i", Json.obj("i" -> Json.fromInt(i)))).toList

    val start = System.nanoTime()
    val state = StateMachine.rebuild(cmds)
    val elapsed = (System.nanoTime() - start) / 1_000_000.0

    assertEquals(state.listKeys("perf", "items").length, 10000)
    println(f"  rebuild 10000 commands: ${elapsed}%.1f ms")
    assert(elapsed < 5000, s"rebuild too slow: ${elapsed}ms") // should be < 1s easily
