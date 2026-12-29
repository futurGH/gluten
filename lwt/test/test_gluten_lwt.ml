(* Runs the I/O loops on a fake socket and a fake protocol, and checks when the
   socket is closed and what the protocol is told. *)

let log = ref []
let record event = log := event :: !log

module Socket = struct
  type socket =
    { reads : int Lwt.t Queue.t
    ; writes : [ `Ok of int | `Closed ] Lwt.t Queue.t
    ; close : unit -> unit Lwt.t
    }

  type addr = unit

  let next queue =
    if Queue.is_empty queue then fst (Lwt.wait ()) else Queue.pop queue

  let read socket _ ~off:_ ~len:_ = next socket.reads
  let writev socket _ = next socket.writes
  let shutdown_receive _ = record "shutdown receive"
  let shutdown_send _ = record "shutdown send"

  let close socket =
    record "close";
    socket.close ()
end

module Protocol = struct
  type t =
    { mutable read_operation : [ `Read | `Yield | `Close ]
    ; mutable write_operation : [ `Write | `Yield | `Close ]
    ; mutable reader : unit -> unit
    ; mutable writer : unit -> unit
    ; on_read : unit -> unit
    ; on_written : unit -> unit
    ; is_closed : bool
    }

  let next_read_operation t = t.read_operation

  let read t _ ~off:_ ~len =
    record "read";
    t.on_read ();
    len

  let read_eof t _ ~off:_ ~len =
    record "read eof";
    t.read_operation <- `Close;
    len

  let yield_reader t k = t.reader <- k

  let next_write_operation t =
    match t.write_operation with
    | `Write ->
      `Write [ { Faraday.buffer = Bigstringaf.create 1; off = 0; len = 1 } ]
    | `Yield -> `Yield
    | `Close -> `Close 0

  let report_write_result t = function
    | `Ok _ ->
      record "written";
      t.on_written ();
      t.write_operation <- `Yield
    | `Closed -> record "write closed"

  let yield_writer t k = t.writer <- k
  let report_exn _ exn = record (Printexc.to_string exn)
  let is_closed t = t.is_closed
  let shutdown _ = record "shutdown"
end

module Server = Gluten_lwt.Server (Socket)
module Client = Gluten_lwt.Client (Socket)

exception Reset

let failed = ref false

(* The loops always run as part of a callback in practice. *)
let in_callback f =
  let promise, resolver = Lwt.wait () in
  Lwt.on_success promise f;
  Lwt.wakeup_later resolver ()

let test
      name
      ~role
      ?(reads = [])
      ?(writes = [])
      ?(close = Lwt.return)
      ~read_operation
      ~write_operation
      ?(on_read = ignore)
      ?(on_written = ignore)
      ?(is_closed = false)
      ?(continue = ignore)
      expected
  =
  log := [];
  let queue elements = Queue.of_seq (List.to_seq elements) in
  let socket = { Socket.reads = queue reads; writes = queue writes; close } in
  let protocol =
    { Protocol.read_operation
    ; write_operation
    ; reader = ignore
    ; writer = ignore
    ; on_read
    ; on_written
    ; is_closed
    }
  in
  in_callback (fun () ->
    let start () =
      match role with
      | `Server ->
        Server.create_connection_handler
          ~read_buffer_size:10
          ~protocol:(module Protocol)
          protocol
          ()
          socket
      | `Client ->
        Client.create
          ~read_buffer_size:10
          ~protocol:(module Protocol)
          protocol
          socket
        |> Lwt.map ignore
    in
    Lwt.async start);
  in_callback (fun () -> continue protocol);
  let actual = List.rev !log in
  if actual <> expected
  then (
    failed := true;
    let show = String.concat ", " in
    Printf.eprintf
      "%s:\n  expected: %s\n  got:      %s\n"
      name
      (show expected)
      (show actual))

let () =
  Lwt.async_exception_hook :=
    fun exn -> record ("async exception: " ^ Printexc.to_string exn)

let () =
  test
    "both loops finish"
    ~role:`Server
    ~read_operation:`Close
    ~write_operation:`Close
    [ "shutdown receive"; "close" ];

  (* The reader waits for the response, which can't be sent anymore. *)
  test
    "server: the client closed the connection during a response"
    ~role:`Server
    ~writes:[ Lwt.return `Closed ]
    ~read_operation:`Yield
    ~write_operation:`Write
    [ "End_of_file"; "write closed"; "shutdown"; "close" ];
  test
    "server: a write fails"
    ~role:`Server
    ~writes:[ Lwt.fail Reset ]
    ~read_operation:`Yield
    ~write_operation:`Write
    [ Printexc.to_string Reset; "write closed"; "shutdown"; "close" ];

  (* The protocol isn't asked what to do next, or it would respond. *)
  test
    "server: the client closed the connection"
    ~role:`Server
    ~reads:[ Lwt.fail End_of_file ]
    ~read_operation:`Read
    ~write_operation:`Yield
    [ "read eof"; "close" ];
  test
    "server: a read fails"
    ~role:`Server
    ~reads:[ Lwt.return 1; Lwt.fail Reset ]
    ~read_operation:`Read
    ~write_operation:`Yield
    [ "read"; "read eof"; "close" ];
  test
    "server: output after the client is gone"
    ~role:`Server
    ~reads:[ Lwt.fail Reset ]
    ~writes:[ Lwt.return `Closed ]
    ~read_operation:`Read
    ~write_operation:`Yield
    ~continue:(fun t ->
      t.write_operation <- `Write;
      t.writer ())
    [ "read eof"; "close"; "End_of_file"; "write closed"; "shutdown" ];

  (* E.g. a response to an upload that's still being received. *)
  test
    "server: the response is complete, but the request isn't"
    ~role:`Server
    ~reads:[]
    ~read_operation:`Read
    ~write_operation:`Close
    [];
  (* E.g. a websocket. *)
  let eof, disconnect = Lwt.wait () in
  test
    "server: the protocol is closed, but the client is still connected"
    ~role:`Server
    ~reads:[ Lwt.return 1; eof ]
    ~read_operation:`Read
    ~write_operation:`Close
    ~is_closed:true
    ~continue:(fun _ ->
      record "client disconnects";
      Lwt.wakeup_later_exn disconnect End_of_file)
    [ "read"; "shutdown send"; "client disconnects"; "read eof"; "close" ];

  (* What's left has to be sent, and the client may still be receiving it. *)
  let eof, disconnect = Lwt.wait () in
  let raises = ref true in
  test
    "server: a callback raises, but the protocol is closed"
    ~role:`Server
    ~reads:[ eof ]
    ~writes:[ Lwt.return (`Ok 1); Lwt.return (`Ok 1) ]
    ~read_operation:`Read
    ~write_operation:`Write
    ~on_written:(fun () ->
      if !raises
      then (
        raises := false;
        failwith "oops"))
    ~is_closed:true
    ~continue:(fun t ->
      t.write_operation <- `Close;
      t.writer ();
      record "client disconnects";
      Lwt.wakeup_later_exn disconnect End_of_file)
    [ "written"
    ; "written"
    ; "shutdown send"
    ; "client disconnects"
    ; "read eof"
    ; "close"
    ];
  test
    "server: a callback raises"
    ~role:`Server
    ~writes:[ Lwt.return (`Ok 1) ]
    ~read_operation:`Read
    ~write_operation:`Write
    ~on_written:(fun () -> failwith "oops")
    [ "written"
    ; Printexc.to_string (Failure "oops")
    ; "write closed"
    ; "shutdown"
    ; "close"
    ];

  test
    "server: the protocol raises an exception and sends a response"
    ~role:`Server
    ~reads:[ Lwt.return 1 ]
    ~writes:[ Lwt.return (`Ok 1) ]
    ~read_operation:`Read
    ~write_operation:`Yield
    ~on_read:(fun () -> failwith "oops")
    ~continue:(fun t ->
      t.write_operation <- `Write;
      t.writer ();
      t.write_operation <- `Close;
      t.writer ())
    [ "read"; Printexc.to_string (Failure "oops"); "written"; "close" ];

  test
    "client: the server responds after it stopped reading"
    ~role:`Client
    ~reads:[ Lwt.return 1; Lwt.fail End_of_file ]
    ~writes:[ Lwt.return `Closed ]
    ~read_operation:`Yield
    ~write_operation:`Write
    ~continue:(fun t ->
      t.read_operation <- `Read;
      t.reader ())
    [ "write closed"; "read"; "read eof"; "shutdown receive"; "close" ];
  test
    "client: a read fails"
    ~role:`Client
    ~reads:[ Lwt.fail Reset ]
    ~read_operation:`Read
    ~write_operation:`Yield
    [ Printexc.to_string Reset; "write closed"; "shutdown"; "close" ];
  test
    "client: closing the socket fails too"
    ~role:`Client
    ~reads:[ Lwt.fail Reset ]
    ~close:(fun () -> Lwt.fail Reset)
    ~read_operation:`Read
    ~write_operation:`Yield
    [ Printexc.to_string Reset; "write closed"; "shutdown"; "close" ];

  if !failed then exit 1
