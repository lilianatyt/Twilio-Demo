import asyncio
import hmac
import json
import os
import re
import time
import unicodedata

import httpx
from fastapi import Header, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import Response
from openai import APIError, AsyncOpenAI
from twilio.twiml.voice_response import Connect, VoiceResponse

from main_bd import (
    DOMAIN,
    PERFIL,
    PERFILES,
    PRODUCTOS_MENU,
    app,
    avisar_si_no_llega_texto,
    execute_tool,
    pregunto_cierre,
)

CHARLIZE_CANAL_URL = os.getenv("CHARLIZE_CANAL_URL")
CHARLIZE_API_KEY = os.getenv("CHARLIZE_API_KEY")
TOOLS_SECRET = os.getenv("VAPI_TOOLS_SECRET")

charlize = httpx.AsyncClient(timeout=30.0)

if not (CHARLIZE_CANAL_URL and CHARLIZE_API_KEY):
    print("[charlize] Faltan CHARLIZE_CANAL_URL o CHARLIZE_API_KEY en el .env")

MENSAJE_ERROR = "Perdón, tuve un problema con el sistema. ¿Me lo puede repetir?"
DESPEDIDA = "que tenga buen dia"

CHARLIZE_MODO = os.getenv("CHARLIZE_MODO", "canal").strip().lower()
CHARLIZE_VAPI_URL = os.getenv("CHARLIZE_VAPI_URL")
CHARLIZE_VAPI_TOKEN = os.getenv("CHARLIZE_VAPI_TOKEN")

if not (CHARLIZE_VAPI_URL and CHARLIZE_VAPI_TOKEN):
    print("[charlize-stream] Faltan CHARLIZE_VAPI_URL o CHARLIZE_VAPI_TOKEN en el .env")

charlize_stream = AsyncOpenAI(
    api_key=CHARLIZE_VAPI_TOKEN or "sin-token",
    base_url=(CHARLIZE_VAPI_URL or "https://builder.charlizeonline.net/vapi/sin-agente").rstrip("/"),
    timeout=60.0,
    max_retries=0,
)

SALUDO = "Hola, gracias por llamar a Tacos y Tortas TYT. Soy Tito, ¿en qué le puedo ayudar?"
MENSAJE_SIN_RESPUESTA = "Perdón, no tengo esa información. ¿Le puedo ayudar con otra cosa?"
COLGAR = {
    "type": "function",
    "function": {
        "name": "endCall",
        "description": "Termina la llamada.",
        "parameters": {"type": "object", "properties": {}},
    },
}
ETIQUETA = re.compile(r"<\s*[A-Za-z_]+[^<>]*/\s*>")


@app.post("/charlize/twiml")
async def charlize_twiml():
    if CHARLIZE_MODO == "stream":
        return await charlize_stream_twiml()
    response = VoiceResponse()
    connect = Connect()
    connect.conversation_relay(
        url=f"wss://{DOMAIN}/charlize/ws",
        language="es-MX",
        welcomeGreeting="Hola, gracias por llamar a Tacos y Tortas TYT. Soy Tito, ¿en qué le puedo ayudar?",
        ttsProvider="ElevenLabs",
        voice="nmvA11Y688M5reLqDsVm-v4",
        transcriptionProvider="Deepgram",
        hints="TYT,Tacos y Tortas TYT,trompo,suadero,bistec,milanesa,limonada,jamaica",
        interruptible="any",
        preemptible="true",
        **PERFILES[PERFIL],
    )
    response.append(connect)
    response.say(
        "Gracias por llamar a Tacos y Tortas TYT. Que tenga buen día.",
        voice="ElevenLabs.nmvA11Y688M5reLqDsVm",
        language="es-MX",
    )
    response.hangup()
    print(f"[charlize twiml] perfil={PERFIL}")
    return Response(content=str(response), media_type="text/xml")


def sin_acentos(texto: str) -> str:
    texto = unicodedata.normalize("NFD", texto.lower())
    return "".join(c for c in texto if unicodedata.category(c) != "Mn")


async def preguntar_a_charlize(call_sid: str | None, texto: str) -> str:
    if not (CHARLIZE_CANAL_URL and CHARLIZE_API_KEY):
        print(f"[{call_sid}] Faltan CHARLIZE_CANAL_URL o CHARLIZE_API_KEY en el .env")
        return MENSAJE_ERROR
    inicio = time.perf_counter()
    try:
        r = await charlize.post(
            CHARLIZE_CANAL_URL,
            headers={"Authorization": f"Bearer {CHARLIZE_API_KEY}"},
            json={"usuario": call_sid or "sin-callsid", "mensaje": texto},
        )
    except httpx.HTTPError as e:
        print(f"[{call_sid}] No se pudo conectar con Charlize: {e!r}")
        return MENSAJE_ERROR
    ms = (time.perf_counter() - inicio) * 1000
    if r.status_code != 200:
        print(f"[{call_sid}] Charlize respondió HTTP {r.status_code}: {r.text[:300]} ({ms:.0f} ms)")
        return MENSAJE_ERROR
    try:
        datos = r.json()
        respuesta = (datos.get("respuesta") or "").strip()
    except (ValueError, AttributeError):
        print(f"[{call_sid}] Respuesta de Charlize no válida: {r.text[:300]}")
        return MENSAJE_ERROR
    print(f"[{call_sid}] Charlize accion={datos.get('accion')} ({ms:.0f} ms)")
    return respuesta or MENSAJE_ERROR


@app.websocket("/charlize/ws")
async def charlize_ws(websocket: WebSocket):
    await websocket.accept()
    call_sid = None
    messages: list[dict] = []
    espera: asyncio.Task | None = None
    try:
        while True:
            data = json.loads(await websocket.receive_text())
            tipo = data.get("type")

            if tipo == "prompt" and espera:
                espera.cancel()
                espera = None

            if tipo == "setup":
                call_sid = data.get("callSid")
                print(f"[{call_sid}] Call connected (Charlize)")

            elif tipo == "prompt" and data.get("last"):
                texto = data["voicePrompt"]
                print(f"[{call_sid}] Caller: {texto}")
                messages.append({"role": "user", "content": texto})
                respuesta = await preguntar_a_charlize(call_sid, texto)

                if DESPEDIDA in sin_acentos(respuesta) and pregunto_cierre(messages):
                    print(f"[{call_sid}] Tito terminó la llamada")
                    await websocket.send_text(json.dumps({
                        "type": "end",
                        "handoffData": json.dumps({"reasonCode": "fin-de-llamada"}),
                    }))
                    messages.append({"role": "assistant", "content": respuesta})
                    continue

                await websocket.send_text(json.dumps({"type": "text", "token": respuesta, "last": True}))
                messages.append({"role": "assistant", "content": respuesta})
                print(f"[{call_sid}] Tito: {respuesta}")

            elif tipo == "interrupt":
                spoken = data.get("utteranceUntilInterrupt", "")
                print(f"[{call_sid}] Interrupted after: '{spoken}'")
                if messages and messages[-1]["role"] == "assistant":
                    if spoken:
                        messages[-1]["content"] = spoken
                    else:
                        messages.pop()
                if espera:
                    espera.cancel()
                espera = asyncio.create_task(avisar_si_no_llega_texto(websocket, call_sid, messages))

            elif tipo == "error":
                print(f"[{call_sid}] Conversation Relay error: {data.get('description')}")
    except WebSocketDisconnect:
        print(f"[{call_sid}] Call ended (Charlize)")
    finally:
        if espera:
            espera.cancel()


@app.post("/charlize-stream/twiml")
async def charlize_stream_twiml():
    response = VoiceResponse()
    connect = Connect()
    connect.conversation_relay(
        url=f"wss://{DOMAIN}/charlize-stream/ws",
        language="es-MX",
        welcomeGreeting=SALUDO,
        ttsProvider="ElevenLabs",
        voice="nmvA11Y688M5reLqDsVm-v4",
        transcriptionProvider="Deepgram",
        hints="TYT,Tacos y Tortas TYT,trompo,suadero,bistec,milanesa,limonada,jamaica",
        interruptible="any",
        preemptible="true",
        **PERFILES[PERFIL],
    )
    response.append(connect)
    response.hangup()
    print(f"[charlize-stream twiml] perfil={PERFIL}")
    return Response(content=str(response), media_type="text/xml")


def segundos_para_decir(texto: str) -> float:
    return min(8.0, 1.0 + 0.07 * len(texto))


async def enviar_texto(websocket: WebSocket, texto: str, last: bool = False) -> None:
    await websocket.send_text(json.dumps({"type": "text", "token": texto, "last": last}))


async def responder_stream(websocket: WebSocket, call_sid: str | None, messages: list[dict]) -> tuple[str, bool]:
    texto = ""
    pendiente = ""
    nombres_tools: dict[int, str] = {}
    inicio = time.perf_counter()
    primera = None
    try:
        stream = await charlize_stream.chat.completions.create(
            model="charlize",
            messages=messages,
            tools=[COLGAR],
            stream=True,
            extra_body={"call": {"id": call_sid or "sin-callsid"}},
        )
        async for chunk in stream:
            if not chunk.choices:
                continue
            delta = chunk.choices[0].delta
            for tc in delta.tool_calls or []:
                if tc.function and tc.function.name:
                    nombres_tools[tc.index] = nombres_tools.get(tc.index, "") + tc.function.name
            if delta.content:
                if primera is None:
                    primera = time.perf_counter() - inicio
                pendiente = ETIQUETA.sub("", pendiente + delta.content)
                corte = pendiente.rfind("<")
                if corte != -1 and ">" not in pendiente[corte:]:
                    parte, pendiente = pendiente[:corte], pendiente[corte:]
                else:
                    parte, pendiente = pendiente, ""
                if parte:
                    texto += parte
                    await enviar_texto(websocket, parte)
        parte = ETIQUETA.sub("", pendiente)
        if parte:
            texto += parte
            await enviar_texto(websocket, parte)
    except (APIError, httpx.HTTPError) as e:
        print(f"[{call_sid}] Error con Charlize: {e!r}")
        if not texto:
            texto = MENSAJE_ERROR
            await enviar_texto(websocket, texto)

    colgar = "endCall" in nombres_tools.values()
    texto = " ".join(texto.split())
    if not texto and not colgar:
        texto = MENSAJE_SIN_RESPUESTA
        await enviar_texto(websocket, texto)
    await enviar_texto(websocket, "", last=True)

    total = time.perf_counter() - inicio
    primera_txt = f"{primera:.2f}s" if primera is not None else "-"
    print(f"[{call_sid}] Charlize primera palabra {primera_txt}, total {total:.2f}s")
    return texto, colgar


@app.websocket("/charlize-stream/ws")
async def charlize_stream_ws(websocket: WebSocket):
    await websocket.accept()
    call_sid = None
    messages: list[dict] = [{"role": "assistant", "content": SALUDO}]
    espera: asyncio.Task | None = None
    try:
        while True:
            data = json.loads(await websocket.receive_text())
            tipo = data.get("type")

            if tipo == "prompt" and espera:
                espera.cancel()
                espera = None

            if tipo == "setup":
                call_sid = data.get("callSid")
                print(f"[{call_sid}] Call connected (Charlize stream)")

            elif tipo == "prompt" and data.get("last"):
                texto = data["voicePrompt"]
                print(f"[{call_sid}] Caller: {texto}")
                messages.append({"role": "user", "content": texto})
                respuesta, colgar = await responder_stream(websocket, call_sid, messages)
                if respuesta:
                    messages.append({"role": "assistant", "content": respuesta})
                    print(f"[{call_sid}] Tito: {respuesta}")
                if colgar:
                    print(f"[{call_sid}] Tito terminó la llamada")
                    await asyncio.sleep(segundos_para_decir(respuesta))
                    await websocket.send_text(json.dumps({
                        "type": "end",
                        "handoffData": json.dumps({"reasonCode": "fin-de-llamada"}),
                    }))

            elif tipo == "interrupt":
                spoken = data.get("utteranceUntilInterrupt", "")
                print(f"[{call_sid}] Interrupted after: '{spoken}'")
                if messages and messages[-1]["role"] == "assistant":
                    if spoken:
                        messages[-1]["content"] = spoken
                    else:
                        messages.pop()
                if espera:
                    espera.cancel()
                espera = asyncio.create_task(avisar_si_no_llega_texto(websocket, call_sid, messages))

            elif tipo == "error":
                print(f"[{call_sid}] Conversation Relay error: {data.get('description')}")
    except (WebSocketDisconnect, RuntimeError):
        print(f"[{call_sid}] Call ended (Charlize stream)")
    finally:
        if espera:
            espera.cancel()


HERRAMIENTAS = {"consultar_estatus_pedido", "crear_pedido", "modificar_pedido", "cancelar_pedido"}
NUMEROS_CON_LETRA = {
    "un": 1, "uno": 1, "una": 1, "dos": 2, "tres": 3, "cuatro": 4, "cinco": 5,
    "seis": 6, "siete": 7, "ocho": 8, "nueve": 9, "diez": 10,
}
FORMATO = (
    'Manda "productos" como cantidad y producto separados por comas, por ejemplo: '
    '"3 taco de suadero, 1 limonada". Usa solo estos nombres: ' + ", ".join(PRODUCTOS_MENU) + "."
)


class ProductosInvalidos(ValueError):
    pass


def clave_producto(texto: str) -> str:
    palabras = sin_acentos(texto).replace(".", " ").split()
    return " ".join(p.rstrip("s") for p in palabras if p != "de")


MENU_POR_CLAVE = {clave_producto(p): p for p in PRODUCTOS_MENU}


def leer_productos(valor) -> list[dict]:
    if valor is None or (isinstance(valor, str) and not valor.strip()):
        return []
    if isinstance(valor, str) and valor.strip().startswith("["):
        try:
            valor = json.loads(valor)
        except ValueError:
            raise ProductosInvalidos(f"No entendí los productos. {FORMATO}")
    if isinstance(valor, list):
        partes = []
        for p in valor:
            if not isinstance(p, dict):
                raise ProductosInvalidos(f"No entendí los productos. {FORMATO}")
            producto = str(p.get("producto", ""))
            partes.append((str(p.get("cantidad", "")), producto, producto))
    elif isinstance(valor, str):
        partes = []
        for pieza in re.split(r",|;|\n|\by\b", valor, flags=re.IGNORECASE):
            pieza = pieza.strip()
            if not pieza:
                continue
            al_final = re.match(r"^(\D.*?)\s*[x:]?\s*(\d+)$", pieza)
            al_inicio = re.match(r"^(\w+)\s+(.+)$", pieza)
            if al_final:
                partes.append((al_final.group(2), al_final.group(1), pieza))
            elif al_inicio:
                partes.append((al_inicio.group(1), al_inicio.group(2), pieza))
            else:
                raise ProductosInvalidos(f'No entendí "{pieza}". {FORMATO}')
    else:
        raise ProductosInvalidos(f"No entendí los productos. {FORMATO}")

    cantidades: dict[str, int] = {}
    for cantidad_texto, producto_texto, pieza in partes:
        cantidad_texto = sin_acentos(cantidad_texto.strip())
        if cantidad_texto.isdigit():
            cantidad = int(cantidad_texto)
        elif cantidad_texto in NUMEROS_CON_LETRA:
            cantidad = NUMEROS_CON_LETRA[cantidad_texto]
        else:
            raise ProductosInvalidos(f'Falta la cantidad en "{pieza.strip()}". {FORMATO}')
        producto = MENU_POR_CLAVE.get(clave_producto(producto_texto))
        if not producto:
            raise ProductosInvalidos(f'"{producto_texto.strip()}" no está en el menú. {FORMATO}')
        if cantidad < 1:
            raise ProductosInvalidos(f'La cantidad de "{producto}" debe ser al menos uno.')
        cantidades[producto] = cantidades.get(producto, 0) + cantidad
    return [{"producto": p, "cantidad": c} for p, c in cantidades.items()]


@app.post("/charlize/herramientas/{nombre}")
async def herramienta_charlize(nombre: str, request: Request, authorization: str | None = Header(default=None)):
    if not TOOLS_SECRET:
        raise HTTPException(503, "VAPI_TOOLS_SECRET no está configurado")
    esperado = f"Bearer {TOOLS_SECRET}".encode()
    if not authorization or not hmac.compare_digest(authorization.encode(), esperado):
        raise HTTPException(401, "No autorizado")
    if nombre not in HERRAMIENTAS:
        raise HTTPException(404, "Herramienta desconocida")
    try:
        args = await request.json()
    except ValueError:
        raise HTTPException(400, "Body inválido")
    if not isinstance(args, dict):
        raise HTTPException(400, "Body inválido")

    try:
        productos = leer_productos(args.get("productos"))
    except ProductosInvalidos as e:
        print(f"[charlize] Tool {nombre}: productos no válidos {args.get('productos')!r}")
        return {"resultado": str(e)}

    if nombre == "crear_pedido":
        if not productos:
            return {"resultado": f"Falta al menos un producto con su cantidad. {FORMATO}"}
        datos = {"nombre": args.get("nombre", ""), "direccion": args.get("direccion", ""), "productos": productos}
    elif nombre == "modificar_pedido":
        datos = {"numero_pedido": str(args.get("numero_pedido", ""))}
        if args.get("direccion"):
            datos["direccion"] = args["direccion"]
        if productos:
            datos["productos"] = productos
        if len(datos) == 1:
            return {"resultado": "No se indicó ningún cambio. Pregúntale al cliente qué quiere cambiar."}
    else:
        datos = {"numero_pedido": str(args.get("numero_pedido", ""))}

    inicio = time.perf_counter()
    resultado = await execute_tool(nombre, datos)
    ms = (time.perf_counter() - inicio) * 1000
    print(f"[charlize] Tool {nombre}({datos}) -> {resultado} ({ms:.0f} ms)")
    return {"resultado": resultado}
