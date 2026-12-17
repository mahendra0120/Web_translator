#events.py 
----> In-process pub/sub for translation progress (pairs with DB persistence).
#main.py 
---> CORSMidleware code section --->  enable CORS
---> background_tasks code section --->  Work continues in the background even if the client disconnects.
---> stream_translation_progress  
    ---> Hybrid streaming: subscribe to live progress while the background worker
    writes to the DB. Replays persisted results first so reconnects catch up.
    ---> try section ---> Catch up from DB (works after reconnect / if pub/sub was missed).
    ---> while True code section ---> Live updates from the background worker (+ periodic DB poll).
        ---> except AsyncTimeout.error ---> Fallback poll: pick up rows if a pub/sub event was missed.
            ---> try section ---> above yield SSE code section ---> Keep-alive so proxies do not close idle streams.
---> get_translation_status ---> HTML poll / results fallback when the client is not on the SSE stream.
#utils.py
---> asyncio.Semaphore(2) ---> Adjust to 1 if the provider strictly allows 1 concurrent stream on your plan.
---> translate_text_streaming ---> Stream LLM tokens; publish each character over the event bus for live UI.
    ---> except section ---> delay --->  2s, 4s, 8s
---> retry_save ---> Persist one translation with backoff if the DB connection briefly drops.
---> update_request ---> Update the parent request status with backoff if the DB is briefly unreachable.
---> process_translations 
    ---> Background worker: streams languages concurrently, then persists valid results to SQL.
    ---> translate_one ---> above if index > 0 ---> Small stagger avoids burst 429s while keeping streams concurrent.
---> cleanup_expired_requests ---> Delete translation requests and child rows older than max_age_hours.
---> cleanup_translation_request ---> Remove a finished request and its rows so later traffic stays fast.