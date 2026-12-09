import random
import uuid
from locust import HttpUser, between, task


class ConcertFanUser(HttpUser):
    """
    Simulates realistic flash-sale concert rush traffic:
      1. Enter virtual waiting room
      2. Fetch cached seat map bitmap (with ETag)
      3. Request best available contiguous seats or target front-row hot seats
      4. Hold seats and complete idempotent payment (~75% conversion, ~25% abandonment)
    """

    wait_time = between(0.2, 1.5)

    def on_start(self) -> None:
        self.user_id = f"fan_{uuid.uuid4().hex[:12]}"
        self.show_id = "show-42"
        self.etag = None
        self.queue_token = None

        res = self.client.post(
            f"/shows/{self.show_id}/queue",
            json={
                "user_id": self.user_id,
                "requests_per_min": random.uniform(2.0, 15.0),
                "hold_release_ratio": random.uniform(0.0, 0.2),
                "session_age_seconds": random.uniform(15.0, 300.0),
                "seats_requested": 2,
            },
            name="/shows/[id]/queue",
        )
        if res.status_code == 200:
            self.queue_token = res.json().get("queue_token")

    @task(3)
    def view_seat_map(self) -> None:
        headers = {"If-None-Match": self.etag} if self.etag else {}
        with self.client.get(
            f"/shows/{self.show_id}/seats",
            headers=headers,
            name="/shows/[id]/seats",
            catch_response=True,
        ) as resp:
            if resp.status_code == 200:
                self.etag = resp.json().get("etag")
                resp.success()
            elif resp.status_code == 304:
                resp.success()

    @task(2)
    def hold_and_buy_seats(self) -> None:
        # 60% target contested front rows (R001-R015), 40% spread across arena
        if random.random() < 0.6:
            row = random.randint(1, 15)
        else:
            row = random.randint(16, 500)
        col = random.randint(1, 99)
        seat_ids = [f"R{row:03d}-S{col:03d}", f"R{row:03d}-S{col+1:03d}"]

        headers = {"X-Queue-Token": self.queue_token} if self.queue_token else {}
        with self.client.post(
            f"/shows/{self.show_id}/holds",
            headers=headers,
            json={"user_id": self.user_id, "seat_ids": seat_ids},
            name="/shows/[id]/holds",
            catch_response=True,
        ) as hold_resp:
            if hold_resp.status_code == 409:
                # Expected contention under flash sale
                hold_resp.success()
                return
            if hold_resp.status_code == 429:
                # Held in waiting room
                hold_resp.success()
                return
            if hold_resp.status_code != 201:
                hold_resp.failure(f"Unexpected hold status: {hold_resp.status_code}")
                return

            hold_id = hold_resp.json()["hold_id"]
            hold_resp.success()

        # 25% of users abandon their hold (testing natural TTL expiry)
        if random.random() < 0.25:
            return

        idem_key = f"idem_{hold_id}"
        with self.client.post(
            f"/holds/{hold_id}/pay",
            headers={"Idempotency-Key": idem_key},
            json={"user_id": self.user_id},
            name="/holds/[id]/pay",
            catch_response=True,
        ) as pay_resp:
            if pay_resp.status_code == 200:
                pay_resp.success()
            else:
                pay_resp.failure(f"Payment failed: {pay_resp.status_code}")
