"""Which `events.city` values belong to each site, shared by the dashboard and the social job."""

# Grouped by metro area: Houston/Woodlands/Sugar Land/Galveston are all "Houston" for now.
HOST_CITY_GROUPS = {
    'houeventlist.com': ['Houston', 'The Woodlands', 'Sugar Land', 'Galveston', 'Humble', 'Tomball', 'Katy', 'Kemah'],
    'atxeventlist.com': ['Austin'],
    'dfweventlist.com': ['Dallas', 'Fort Worth', 'Arlington', 'Irving', 'Grand Prairie', 'Garland', 'Plano',
                         'Richardson', 'Addison', 'Carrollton', 'Denton', 'Frisco', 'McKinney', 'Grapevine'],
}
