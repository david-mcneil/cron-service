// Runs the compiled service, and passes commands to it.

// The service is compiled for a system interface called WASI, and these are the only
// functions of it that it asks for. None of them reaches outside the page.
function systemFunctions(memory) {
  const view = () => new DataView(memory().buffer);
  return {
    environ_get: () => 0,
    environ_sizes_get(count, size) {
      view().setUint32(count, 0, true);
      view().setUint32(size, 0, true);
      return 0;
    },
    clock_time_get(clock, precision, result) {
      view().setBigUint64(result, BigInt(Math.round(performance.now() * 1e6)), true);
      return 0;
    },
    random_get(start, length) {
      crypto.getRandomValues(new Uint8Array(memory().buffer, start, length));
      return 0;
    },
    fd_write(file, parts, count, written) {
      let text = "", length = 0;
      for (let part = parts; part < parts + 8 * count; part += 8) {
        const bytes = new Uint8Array(memory().buffer, view().getUint32(part, true), view().getUint32(part + 4, true));
        text += new TextDecoder().decode(bytes);
        length += bytes.length;
      }
      console.error(text);
      view().setUint32(written, length, true);
      return 0;
    },
    poll_oneoff: () => 0,
    proc_exit(code) { throw new Error(`the service ended with code ${code}`); },
    sched_yield: () => 0,
  };
}

// Returns a function that runs a command and returns what the page has to draw.
async function loadService(bytes) {
  let memory = null;
  const imports = { wasi_snapshot_preview1: systemFunctions(() => memory) };
  const { instance } = await WebAssembly.instantiate(bytes, imports);
  const service = instance.exports;
  memory = service.memory;
  service._initialize?.();
  return command => {
    const text = new TextEncoder().encode(JSON.stringify(command));
    const start = service.input(text.length);
    new Uint8Array(memory.buffer, start, text.length).set(text);
    const length = service.run();
    const answer = JSON.parse(new TextDecoder().decode(new Uint8Array(memory.buffer, service.output(), length)));
    if (answer.error !== undefined) throw new Error(answer.error);
    return answer.view;
  };
}
