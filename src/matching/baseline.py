# rules baseline: same email OR same phone OR (same normalised name + city + company).
# simple and explainable - the learned matcher (model.py) has to beat this.


def rules_match(a, b):
    if a.get("email") and a["email"] == b.get("email"):
        return 1.0, "same email"
    if a.get("phone") and a["phone"] == b.get("phone"):
        return 1.0, "same phone"
    if (a.get("name_key") and a["name_key"] == b.get("name_key") and a.get("location") and a["location"] == b.get("location")
            and a.get("company") and a["company"] == b.get("company")):
        return 1.0, "same name + city + company"
    return 0.0, None
