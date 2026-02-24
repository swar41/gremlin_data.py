import json
import re
from gremlin_python.driver import client, serializer

# ===== COSMOS DB CONFIG =====
GREMLIN_ENDPOINT = "wss://historical-graph-db.gremlin.cosmos.azure.com:443/"
DATABASE = "graph_db"
COLLECTION = "historical_events"
PRIMARY_KEY = "YOUR_COSMOS_DB_PRIMARY_KEY_HERE"

gremlin_client = client.Client(
    GREMLIN_ENDPOINT,
    'g',
    username=f"/dbs/{DATABASE}/colls/{COLLECTION}",
    password=PRIMARY_KEY,
    message_serializer=serializer.GraphSONSerializersV2d0()
)

def sanitize_string(value: str) -> str:
    """
    Remove or replace characters that break Gremlin inline string queries.
    Strips: single quotes, double quotes, parentheses, backslashes, newlines.
    """
    return re.sub(r"[\'\"\\()\r\n]", "", value).strip()

def make_vertex_id(value: str) -> str:
    """
    Create a safe vertex ID from a participant name.
    Replaces spaces with underscores and removes unsafe characters.
    """
    safe = re.sub(r"[\'\"\\()\r\n,]", "", value)
    return safe.replace(" ", "_").strip()

# ===== LOAD JSON =====
with open("cleaned_events.json", "r", encoding="utf-8") as f:
    events = json.load(f)

for event in events:

    event_id = event.get("id")
    raw_name = event.get("eventLabel", "")
    event_name = sanitize_string(raw_name)
    start_time = event.get("startTime")

    if not event_id or not event_name:
        print("Skipping invalid record:", event)
        continue

    # Extract year from startTime
    start_year = None
    if start_time:
        try:
            start_year = int(str(start_time)[:4])
        except ValueError:
            pass

    # ---- UPSERT EVENT ----
    event_query = f"""
    g.V('{event_id}').fold().
      coalesce(unfold(),
               addV('Event')
               .property('id','{event_id}')
               .property('pk','event')
               .property('name','{event_name}')
    """

    if start_year:
        event_query += f".property('start_year',{start_year})"

    event_query += ")"

    try:
        gremlin_client.submit(event_query).all().result()
    except Exception as e:
        print(f"Error upserting event '{event_id}': {e}")
        continue

    # ---- ADD PARTICIPANTS ----
    for participant in event.get("participants", []):

        p_id = make_vertex_id(participant)
        p_name = sanitize_string(participant)

        if not p_id or not p_name:
            print(f"Skipping invalid participant: {participant!r}")
            continue

        participant_query = f"""
        g.V('{p_id}').fold().
          coalesce(unfold(),
                   addV('Participant')
                   .property('id','{p_id}')
                   .property('pk','participant')
                   .property('name','{p_name}')
          )
        """

        try:
            gremlin_client.submit(participant_query).all().result()
        except Exception as e:
            print(f"Error upserting participant '{p_id}': {e}")
            continue

        # ---- CREATE EDGE SAFELY ----
        edge_query = f"""
        g.V('{p_id}')
         .coalesce(
             outE('INVOLVED_IN').where(inV().hasId('{event_id}')),
             addE('INVOLVED_IN').to(g.V('{event_id}'))
         )
        """

        try:
            gremlin_client.submit(edge_query).all().result()
        except Exception as e:
            print(f"Error creating edge '{p_id}' -> '{event_id}': {e}")
            continue

print("Data inserted successfully.")
gremlin_client.close()