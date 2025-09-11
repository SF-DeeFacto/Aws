import pyshorteners as ps

def make_url_shorter(link: str):
    sh = ps.Shortener()
    short_url = sh.tinyurl.short(link)
    return short_url