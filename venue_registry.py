"""Venues we don't scrape, and resolving an aggregator listing's venue to a known one.

An aggregator event at a venue we scrape is skipped (one source per venue); at a reference
venue it's saved under that venue's name; anywhere else it's saved under the name as read
and flagged new_venue for review."""
import re
from difflib import SequenceMatcher

# Venues listed by aggregator calendars but not scraped (seeded 2026-12-16 from houcalendar.com).
# name: what rows are saved under; aliases: other listing spellings; rooms: {listing name: room},
# saved as location; address: street line, a fallback when no name matches; city when not Houston;
# url: the venue's own site (venue_url); skip: listings there are dropped.
REFERENCE_VENUES = {
    'alley_theatre': {'name': 'Alley Theatre', 'address': '615 Texas St'},
    'wortham_theater_center': {'name': 'Wortham Center', 'aliases': ['Wortham Theater Center'], 'address': '501 Texas Ave.', 'rooms': {'Wortham Theater Center - Cullen Theater': 'Cullen Theater', 'Wortham Theater Center - Brown Theater': 'Brown Theater'}},
    'asia_society_texas_center': {'name': 'Asia Society Texas Center', 'address': '1370 Southmore Blvd.'},
    'jones_hall_for_the_performing_arts': {'name': 'Jones Hall', 'aliases': ['Jones Hall for the Performing Arts'], 'address': '615 Louisiana St.'},
    'sawyer_yards': {'name': 'Sawyer Yards', 'address': '2101 Winter St'},
    'contemporary_arts_museum_houston_camh': {'name': 'Contemporary Arts Museum Houston (CAMH)', 'address': '5216 Montrose'},
    'italian_cultural_center_milford_house': {'name': 'Italian Cultural Center - Milford House', 'address': '1101 Milford Street'},
    'the_houston_saengerbund': {'name': 'The Houston Saengerbund', 'address': '1703 Heights Blvd'},
    'hobby_center_for_the_performing_arts': {'name': 'Hobby Center', 'aliases': ['Hobby Center for the Performing Arts'], 'address': '800 Bagby', 'rooms': {'Hobby Center - Zilkha Hall': 'Zilkha Hall'}},
    'houston_museum_of_natural_science': {'name': 'Houston Museum of Natural Science', 'address': '5555 Hermann Park Drive'},
    'houston_center_for_contemporary_craft': {'name': 'Houston Center for Contemporary Craft', 'address': '4848 Main Street'},
    'match_houston_midtown_arts_and_theater_c': {'name': 'MATCH Houston (Midtown Arts and Theater Center Houston)', 'address': '3400 Main St.'},
    'christ_the_king_lutheran_church': {'name': 'Christ the King Lutheran Church', 'address': '2353 Rice Boulevard', 'aliases': ['Christ the King Lutheran Church - Rice Village Campus']},
    'russian_cultural_center_our_texas': {'name': 'Russian Cultural Center "Our Texas"', 'address': '2337 Bissonnet St'},
    'the_health_museum': {'name': 'The Health Museum', 'address': '1515 Hermann Drive'},
    'company_onstage': {'name': 'Company OnStage', 'address': '5720 Bellaire Blvd Suite G'},
    'university_of_houston_moores_opera_house': {'name': 'University of Houston - Moores Opera House', 'address': '3800 Cullen Blvd.'},
    'buffalo_bayou_park_cistern': {'name': 'Buffalo Bayou Park Cistern', 'address': '105 Sabine St'},
    'houston_public_library_central_jesse_h_j': {'name': 'Houston Public Library - Central (Jesse H. Jones)', 'address': '500 McKinney'},
    'st_paul_s_united_methodist_church': {'name': "St. Paul's United Methodist Church", 'address': '5501 Main Street'},
    'julia_ideson_building': {'name': 'Julia Ideson Building', 'address': '550 McKinney St'},
    'lawndale_art_center': {'name': 'Lawndale Art Center', 'address': '4912 Main St.'},
    'the_menil_drawing_institute': {'name': 'The Menil Drawing Institute', 'address': '1412 W. Main St.'},
    'the_menil_collection': {'name': 'The Menil Collection', 'address': '1533 Sul Ross Street'},
    'museum_of_fine_arts_houston': {'name': 'Museum of Fine Arts, Houston', 'address': '1001 Bissonnet Street', 'rooms': {'Museum of Fine Arts - Caroline Wiess Law Building': 'Caroline Wiess Law Building', 'Museum of Fine Arts - Nancy & Rich Kinder Building': 'Nancy & Rich Kinder Building'}},
    'the_deluxe_theater': {'name': 'The DeLuxe Theater', 'address': '3303 Lyons Avenue'},
    'levy_park': {'name': 'Levy Park', 'address': '3801 Eastside St'},
    'saltgrass_steakhouse': {'name': 'Saltgrass Steakhouse', 'address': '1803 Shepherd Drive'},
    'the_mood_room_garden_and_bar': {'name': 'The Mood Room Garden and Bar', 'address': '711 Milby St Suite 39'},
    'czech_cultural_center_houston_czech_cent': {'name': 'Czech Cultural Center Houston (Czech Center Museum Houston)', 'address': '4920 San Jacinto'},
    'rice_cinema': {'name': 'Rice Cinema', 'address': '6100 Main St'},
    'gloria_dei_lutheran_church': {'name': 'Gloria Dei Lutheran Church', 'address': '18220 Upper Bay Road'},
    'nicole_longnecker_gallery': {'name': 'Nicole Longnecker Gallery', 'address': '1440 Greengrass Dr.'},
    'sabine_street_studios': {'name': 'Sabine Street Studios', 'address': '1907 Sabine Street Studios'},
    'pedalisa_art_houston_sugarland_studio': {'name': 'Pedalisa Art Houston Sugarland Studio', 'address': '2309 Williams Trace Blvd', 'city': 'Sugar Land'},
    'the_heritage_society': {'name': 'The Heritage Society', 'address': '1100 Bagby'},
    'saint_arnold_brewing_company': {'name': 'Saint Arnold Brewing Company', 'address': '2000 Lyons Ave'},
    'the_african_american_library_at_the_greg': {'name': 'The African American Library at the Gregory School', 'address': '1300 Victor St.'},
    'pearl_fincher_museum_of_fine_arts': {'name': 'Pearl Fincher Museum of Fine Arts', 'address': '6815 Cypresswood Drive', 'city': 'Spring'},
    'andrew_durham_gallery': {'name': 'Andrew Durham Gallery', 'address': '1821 W. Alabama St.'},
    'alice_mckean_young_neighborhood_library': {'name': 'Alice McKean Young Neighborhood Library', 'address': '5107 Griggs Rd'},
    'workshop_houston': {'name': 'Workshop Houston', 'address': '3615 Sauer Street'},
    'basket_books_and_art': {'name': 'Basket Books and Art', 'address': '115 Hyde Park Blvd'},
    'university_of_houston_clear_lake_bayou_t': {'name': 'University of Houston - Clear Lake - Bayou Theater', 'address': '2700 Bay Area Blvd Bayou Building'},
    'allen_s_landing': {'name': "Allen's Landing", 'address': '1019 Commerce St'},
    'station_theater': {'name': 'Station Theater', 'address': '2000 Nance St Ste A-100'},
    'art_factory': {'name': 'Art Factory', 'address': '1125 Providence St.'},
    'memorial_hermann_texas_medical_center': {'name': 'Memorial Hermann-Texas Medical Center', 'address': '6411 Fannin St'},
    'christ_church_cathedral': {'name': 'Christ Church Cathedral', 'address': '1117 Texas Avenue'},
    'cypress_creek_high_school_s_theater': {'name': "Cypress Creek High School's Theater", 'address': '9815 Grant Rd'},
    'trinity_lutheran_church_downtown': {'name': 'Trinity Lutheran Church Downtown', 'address': '500 Washington Avenue'},
    'houston_swing_dance_society': {'name': 'Houston Swing Dance Society', 'address': '110 Milby St Suite A1'},
    'ovations': {'name': 'Ovations', 'address': '2536 Times Blvd'},
    'houston_piano_company': {'name': 'Houston Piano Company', 'address': '1600 West 13th Street'},
    'the_centrum': {'name': 'The Centrum', 'address': '6823 Cypresswood Dr.', 'city': 'Spring'},
    'box_13_artspace': {'name': 'Box 13 ArtSpace', 'address': '6700 Harrisburg Blvd.'},
    'blaffer_art_museum_at_the_university_of_': {'name': 'Blaffer Art Museum at the University of Houston', 'address': '4173 Elgin St The University of Houston'},
    'las_perras_cafe': {'name': 'Las Perras Cafe', 'address': '3401 Harrisburg'},
    'archway_gallery_dunlavy': {'name': 'Archway Gallery (Dunlavy)', 'address': '2305 Dunlavy'},
    'artechouse_houston': {'name': 'ARTECHOUSE Houston', 'address': '600 W 6th Street'},
    'hardy_nance_studios': {'name': 'Hardy & Nance Studios', 'address': '902 Hardy St'},
    'silambam_houston': {'name': 'Silambam Houston', 'address': '2016 E Broadway St', 'city': 'Pearland'},
    'rothko_chapel': {'name': 'Rothko Chapel', 'address': '3900 Yupon'},
    'institute_of_contemporary_dance': {'name': 'Institute of Contemporary Dance', 'address': '1302 Houston Ave Suite 300'},
    'tmc3_collaborative_building': {'name': 'TMC3 Collaborative Building', 'address': '7255 Helix Park Avenue'},
    'spring_street_studios': {'name': 'Spring Street Studios', 'address': '1824 Spring Street'},
    'aurora_chapel': {'name': 'Aurora Chapel', 'address': '800 Aurora St.'},
    'community_artists_collective': {'name': "Community Artists' Collective", 'address': '4111 Fannin St Suite 100'},
    'saint_thomas_episcopal_church': {'name': "Saint Thomas' Episcopal Church", 'address': '4900 Jackwood St'},
    'st_philip_presbyterian_church': {'name': 'St. Philip Presbyterian Church', 'address': '4807 San Felipe St'},
    'inprint': {'name': 'Inprint', 'address': '1520 West Main Street'},
    'rice_university_brockman_hall_for_opera': {'name': 'Rice University - Brockman Hall for Opera', 'address': '6100 S. Main'},
    # Listed but not a place: dropped.
    'online_virtual': {'name': 'Online/Virtual Space', 'skip': True},
}

NAME_RATIO = 0.85


def norm_name(s):
    s = (s or '').lower().replace('&', ' and ')
    s = re.sub(r"[’'`.]", '', s)
    s = re.sub(r'[^a-z0-9]+', ' ', s).strip()
    return re.sub(r'^the ', '', s)


def norm_address(s):
    """Street number plus the first word of the street name ('105 Sabine St' -> '105 sabine')."""
    m = re.search(r'\b(\d+)\s+(?:[nsew]\.?\s+|north\s+|south\s+|east\s+|west\s+)?([a-z0-9]+)', (s or '').lower())
    return f"{m.group(1)} {m.group(2)}" if m else None


def _names(cfg):
    return [cfg['name'], *cfg.get('aliases', []), *cfg.get('sub_venues', []), *cfg.get('rooms', {})]


def _name_match(name, candidates, exact=False):
    n = norm_name(name)
    if not n:
        return False
    for cand in candidates:
        c = norm_name(cand)
        if not c:
            continue
        if n == c:
            return True
        if exact:
            continue
        if SequenceMatcher(None, n, c).ratio() >= NAME_RATIO:
            return True
        # Containment only for distinctive names ("Smart Financial Centre at Sugar Land").
        short, long_ = sorted((n, c), key=len)
        if len(short) >= 10 and len(short.split()) >= 2 and re.search(rf'\b{re.escape(short)}\b', long_):
            return True
    return False


def resolve(name, address, scraped_venues, reference_venues=REFERENCE_VENUES):
    """('scraped', key, cfg) | ('reference', key, cfg) | ('unknown', None, None).
    scraped_venues: {key: config} of directly scraped venues (aggregators excluded). Names first;
    an address only decides when exactly one venue has it (a campus shares one street address)."""
    pools = (('scraped', scraped_venues), ('reference', reference_venues))
    for exact in (True, False):  # an exact name anywhere beats a near one
        for kind, pool in pools:
            for key, cfg in pool.items():
                if _name_match(name, _names(cfg), exact):
                    return kind, key, cfg
    addr = norm_address(address)
    if addr:
        hits = [(kind, key, cfg) for kind, pool in pools for key, cfg in pool.items()
                if any(norm_address(a) == addr for a in [cfg.get('address'), *cfg.get('addresses', [])] if a)]
        if len(hits) == 1:
            return hits[0]
    return 'unknown', None, None


def room(name, cfg):
    """The room a listing name points to at a reference venue ('Wortham Theater Center - Cullen Theater')."""
    n = norm_name(name)
    return next((r for listed, r in cfg.get('rooms', {}).items() if norm_name(listed) == n), None)
