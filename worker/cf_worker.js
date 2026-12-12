export default {
  async fetch(request) {
    if (request.method === "OPTIONS") {
      return new Response(null, {
        headers: { "Access-Control-Allow-Origin": "*", "Access-Control-Allow-Methods": "GET,OPTIONS" }
      });
    }
    const target = new URL(request.url).searchParams.get("url");
    if (!target || !/^https?:\/\//i.test(target)) {
      return new Response("Missing valid ?url=", { status: 400, headers: { "Access-Control-Allow-Origin": "*" } });
    }
    const resp = await fetch(target, {
      redirect: "follow",
      headers: {
        "User-Agent": "PersonalAIServicePriceRadar/1.0 (Personal-Price-Research)",
        "Accept": "text/html,application/json,text/csv,*/*"
      }
    });
    const headers = new Headers(resp.headers);
    headers.set("Access-Control-Allow-Origin", "*");
    headers.delete("set-cookie");
    return new Response(resp.body, { status: resp.status, headers });
  }
};
