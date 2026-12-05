// Smoke test for the send_email binding without an email service: argument
// checks, the binding's address restrictions, and the "no service" error.
// (run.sh starts celld without CELLD_EMAIL_URL.)
const expectEqual = (name, got, want) => ({ name, ok: JSON.stringify(got) === JSON.stringify(want), got });
const outcome = async (promise) => {
  try { await promise; return "sent"; } catch (e) { return e.code ?? e.constructor.name; }
};

export default {
  async fetch(request, env) {
    const ok = { from: "bot@example.com", to: "me@example.com", subject: "Hi", text: "Hello" };
    const checks = [
      expectEqual("has send()", typeof env.EMAIL.send, "function"),
      expectEqual("no recipient", await outcome(env.EMAIL.send({ from: "a@example.com", subject: "x", text: "y" })), "TypeError"),
      expectEqual("named address needs a name", await outcome(env.EMAIL.send({ ...ok, from: { email: "a@example.com" } })), "TypeError"),
      expectEqual("raw EmailMessage", await outcome(env.EMAIL.send({ from: "a@example.com", to: "b@example.com", raw: "x" })), "TypeError"),
      expectEqual("51 recipients", await outcome(env.EMAIL.send({ ...ok, to: Array.from({ length: 51 }, (_, i) => `r${i}@example.com`) })), "E_TOO_MANY_RECIPIENTS"),
      expectEqual("sender not allowed", await outcome(env.LOCKED.send({ ...ok, from: "other@example.com" })), "E_SENDER_NOT_VERIFIED"),
      expectEqual("destination not allowed", await outcome(env.LOCKED.send({ ...ok, to: "else@example.com" })), "E_RECIPIENT_NOT_ALLOWED"),
      expectEqual("no email service", await outcome(env.LOCKED.send({ ...ok, from: { email: "bot@example.com", name: "Bot" } })), "E_EMAIL_SENDING_NOT_READY"),
    ];
    const failed = checks.filter((c) => !c.ok);
    return Response.json({ ok: failed.length === 0, failed, checks }, { status: failed.length ? 500 : 200 });
  },
};
