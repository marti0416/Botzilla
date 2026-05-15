from email.mime import image

import discord
import asyncio
import uvicorn
import token
import sqlite3
import copy
import time
import os
from ollama import AsyncClient
from discord.ext import commands
from dotenv import load_dotenv
from main import app, shared_state

# Carica il token dal file .env
load_dotenv()
token = os.getenv('TOKEN')

# Inizializza il database e crea la tabella se non esiste
botzilla_db = sqlite3.connect("botzilla.db")
cursor = botzilla_db.cursor()
cursor.execute("""CREATE TABLE IF NOT EXISTS query_log (
    id INTEGER PRIMARY KEY, 
    query TEXT, 
    img BOOLEAN,
    time_request TIMESTAMP,
    token_request INTEGER, 
    total_duration REAL,
    prompt_eval_duration REAL,
    eval_duration REAL
)""")
botzilla_db.commit()

# Inizializza il bot Discord
intents = discord.Intents.default()
intents.message_content = True
bot = commands.Bot(command_prefix='@Botzilla', intents=intents) # Meglio un prefisso per non confondere i messaggi normali

# Coda asincrona per gestire le richieste in arrivo
coda = asyncio.Queue()
is_processing = False

# Memoria per ogni utente (ID Discord) con le ultime 10 interazioni
memoria = {}
os.makedirs('./img', exist_ok=True)

def log(message):
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {message}")

# Inizializza il client per Ollama
client = AsyncClient(
  host='http://localhost:11434'
)

dashboard_task = None

async def start_dashboard():
    global dashboard_task
    if dashboard_task is not None and not dashboard_task.done():
        log("Dashboard già avviata, salto la nuova creazione del server")
        return

    async def run_dashboard(port: int):
        log(f"Avvio della dashboard su http://localhost:{port}")
        config = uvicorn.Config(app=app, host="localhost", port=port, log_level="info")
        server = uvicorn.Server(config)
        try:
            await server.serve()
        except OSError as e:
            if getattr(e, 'errno', None) == 10048:
                log(f"Porta {port} già in uso")
                raise
            log(f"Errore durante l'avvio della dashboard su porta {port}: {e}")
            raise
        except SystemExit as e:
            log(f"Uvicorn ha terminato con SystemExit({e.code}) su porta {port})")
            raise

    for port in range(8000, 8010):
        try:
            dashboard_task = asyncio.create_task(run_dashboard(port))
            await dashboard_task
            return
        except OSError:
            continue
        except SystemExit:
            break

    log("Impossibile avviare la dashboard su tutte le porte disponibili. Dashboard non avviata.")

async def worker():
    global is_processing
    global memoria
    
    log("Worker avviato")
    is_processing = True
    try:
        while not bot.is_closed() and not coda.empty():
            message, prompt, image_paths = await coda.get()
            log(f"Worker: estratta richiesta {message.id} da user {message.author.id}, queue size iniziale {coda.qsize()}")
            
            prompt = prompt if prompt else "Descrivi cosa vedi in queste immagini."
            img_path = image_paths if len(image_paths) > 0 else None
            utente = message.author.id
            if utente not in memoria:
                log(f"Creazione nuova memoria per utente {utente}")
                memoria[utente] = [
                    {"role": "system", "content": "Sei un assistente utile e amichevole che risponde con frasi concise di massimo 50 parole."}
                ]
            
            user_mgs = {"role": "user", "content": prompt}
            memoria[utente].append(user_mgs)
            
            api_message = copy.deepcopy(memoria[utente])
            if img_path:
                log(f"Aggiunta immagini alla richiesta {message.id}: {img_path}")
                api_message[-1]["images"] = img_path
            
            request = [
                    {"role": "system", "content": "Sei un assistente utile e amichevole che risponde con frasi concise di massimo 50 parole."}
                ] + [user_mgs]
            if img_path:
                log(f"Aggiunta immagini al messaggio API per richiesta {message.id}: {img_path}")
                request[-1]["images"] = img_path
            
            try:
                log(f"Invio richiesta a Ollama per messaggio {message.id} con prompt '{prompt}' e immagini {img_path}")
                model = 'gemma4:31b-cloud' if img_path else 'qwen3.5:2b' # i tempi di elaborazione di immagini sono infiniti in locale, meglio usare il modello cloud.
                
                # Invia la richiesta a Ollama e attende la risposta
                response = await client.chat(
                    model=model,
                    messages=request,
                    think=False,
                    options={
                        "temperature": 0.7,
                        "num_predict": 100,
                        "num_ctx": 4096,
                    },
                )
                # Itera attraverso lo stream per raccogliere la risposta completa
                total_duration = response.get('total_duration', None)
                eval_count = response.get('eval_count', None)
                # Questi valori nei modelli cloud non vengono restituiti
                prompt_eval_duration = response.get('prompt_eval_duration', None)
                eval_duration = response.get('eval_duration', None)

                log(f"Tempo totale per {message.id}: {total_duration}")
                log(f"Tempo di valutazione del prompt per {message.id}: {prompt_eval_duration if prompt_eval_duration is not None else 'N/A'}")
                log(f"Tempo di valutazione per {message.id}: {eval_duration if eval_duration is not None else 'N/A'}")
                cursor.execute("UPDATE query_log SET total_duration = ? WHERE id = ?", (total_duration, message.id))
                cursor.execute("UPDATE query_log SET prompt_eval_duration = ? WHERE id = ?", (prompt_eval_duration, message.id))
                cursor.execute("UPDATE query_log SET eval_duration = ? WHERE id = ?", (eval_duration, message.id))
                cursor.execute("UPDATE query_log SET token_request = ? WHERE id = ?", (eval_count, message.id))
                botzilla_db.commit()
                
                total_seconds = f"{total_duration / 1e9:.2f}s" if total_duration is not None else 'N/A'
                log(f"Ricevuta risposta da Ollama per richiesta {message.id} in {total_seconds}\n Numero token risposta: {eval_count}")
                
                # Aggiorna la memoria dell'utente con la risposta dell'assistente
                memoria[utente].append({"role": "assistant", "content": response.message.get('content', '')})
                if len(memoria[utente]) > 10 + 1:
                    log(f"Memoria utente {utente} supera 10 interazioni, rimuovo le più vecchie")
                    memoria[utente] = [memoria[utente][0]] + memoria[utente][-10:]
                
                await message.channel.send(f"\n{message.author.mention}: {response.message.get('content', '')}")
                log(f"Worker: risposta inviata per richiesta {message.id}")

            except Exception as e:
                log(f"Errore durante l'elaborazione della richiesta {message.id}: {e}")
                await message.channel.send(f"{message.author.mention} Si è verificato un errore durante l'elaborazione del tuo messaggio. Riprova più tardi.")
                if img_path and len(img_path)>=3:
                    await message.channel.send(f"{message.author.mention} ATTENZIONE: hai caricato 3 o più immagini, questo potrebbe aver causato l'errore. Prova a caricare solo 1 o 2 immagini alla volta.")
                
                shared_state["n_a"] += 1
                cursor.execute("UPDATE query_log SET total_duration = ? WHERE id = ?", ('errore', message.id))
                botzilla_db.commit()
            
            finally:
                # Pulizia dei file temporanei e aggiornamento dello stato del bot
                for path in image_paths:
                    if os.path.exists(path):
                        try:
                            os.remove(path)
                            log(f"Eliminazione file temporaneo {path} per richiesta {message.id}")
                        except Exception as e:
                            log(f"ATTENZIONE - Impossibile eliminare il file {path}: {e}")
                
                coda.task_done()
                shared_state["queue_size"] = coda.qsize()
                log(f"Worker: richiesta {message.id} completata, queue size ora {coda.qsize()}")
    finally:
        if not coda.empty() and not bot.is_closed():
            log("Worker: coda non vuota alla terminazione, riavvio del worker")
            asyncio.create_task(worker())
        else:
            is_processing = False
            shared_state["queue_size"] = coda.qsize()
            log("Worker terminato: coda vuota")

@bot.event
async def on_ready():
    log(f'Bot connesso come {bot.user}')
    
    asyncio.create_task(start_dashboard())

@bot.command()
@commands.is_owner()
async def shutdown(ctx):
    log("Shutdown avviato dall'owner")
    await ctx.send("Sto spegnendo il bot. Chiusura connessione col database")
    botzilla_db.close()
    await bot.close()

@bot.event
async def on_message(message):
    date = message.created_at.strftime("%Y-%m-%d %H:%M:%S")

    # Ignora i messaggi dei bot
    if message.author.bot:
        return
    # Ignora i messaggi che non menzionano il bot e non contengono allegati
    if bot.user not in message.mentions and not message.attachments:
        return
    
    # Estrae il prompt rimuovendo la menzione al bot
    prompt = None
    if bot.user in message.mentions:
        log(f"Messaggio {message.id} menziona il bot, estrazione del prompt")
        prompt = message.content.replace(f'<@{bot.user.id}>', '').replace(f'<@!{bot.user.id}>', '').strip()

    # Gestisce gli allegati, salvando solo le immagini e ignorando altri tipi di file
    image_paths = []
    if message.attachments:
        log(f"Messaggio {message.id} contiene allegati, elaborazione degli allegati")
        for attachment in message.attachments:
            if any(attachment.filename.lower().endswith(ext) for ext in ['png', 'jpg', 'jpeg']):
                await attachment.save(f'./img/{attachment.filename}')
                image_paths.append(f'./img/{attachment.filename}')
                log(f"Salvata immagine {attachment.filename} per messaggio {message.id}")
            else:
                await message.channel.send(f"{message.author.mention} L'allegato '{attachment.filename}' non è un'immagine e verrà ignorato.")
                log(f"Allegato ignorato {attachment.filename} in messaggio {message.id}")
                if not prompt:
                    return
    
    # Se l'utente ha menzionato il bot ma non ha fornito né un prompt né immagini, 
    # invia un messaggio di benvenuto e termina l'elaborazione
    if not prompt and not image_paths:
        await message.channel.send(f"{message.author.mention} Ciao! Posso fare qualcosa di utile per te?.")
        log(f"Messaggio {message.id} menziona il bot ma senza prompt o immagini, inviato messaggio di benvenuto")
        return
    
    # Calcola la posizione reale in coda considerando le richieste in attesa e quella in elaborazione
    persone_in_coda = coda.qsize()
    persone_allo_sportello = 1 if is_processing else 0
    posizione_reale = persone_in_coda + persone_allo_sportello + 1
    
    # Inserisce un nuovo record nel database con i dettagli della richiesta, incluso se contiene immagini e la data di creazione
    values = (message.id, prompt if prompt else "Descrivi cosa vedi in queste immagini.", bool(image_paths), date)
    cursor.execute("INSERT INTO query_log (id, query, img, time_request) VALUES (?, ?, ?, ?)", values)
    botzilla_db.commit()
    
    # Invia un messaggio all'utente con la sua posizione in coda e aggiunge la richiesta alla coda asincrona per l'elaborazione
    await message.channel.send(f'\n{message.author.mention} Il tuo messaggio è il numero {posizione_reale} in coda. Attendi pazientemente mentre lo elaboro!')
    await coda.put((message, prompt, image_paths))
    shared_state["queue_size"] = coda.qsize()
    log(f"Messaggio {message.id} messo in coda. queue_size {coda.qsize()}")

    if not is_processing:
        log("Avvio worker dal gestore on_message")
        bot.loop.create_task(worker())
    
bot.run(token)


