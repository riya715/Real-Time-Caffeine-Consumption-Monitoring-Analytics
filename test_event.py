import json
from datetime import datetime

def generate_sample_event():
    event = {
        "user_id": "usr_4821",
        "age_group": "25-34",
        "city": "Bengaluru",
        "beverage_type": "Espresso",
        "brand": "Starbucks",
        "caffeine_mg": 75,
        "cumulative_today_mg": 225,
        "timestamp": datetime.now().isoformat(),
        "source": "web_app"
    }
    return event

event = generate_sample_event()
print(json.dumps(event, indent=2))