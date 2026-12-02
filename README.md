# Job Tracker

A page of entry-level finance jobs near Kennesaw, Georgia (and remote), rebuilt every morning from companies' own job boards.

Live page: https://christopherabel3000-creator.github.io/Job-Tracker/

## How it works

Every morning starting about 9:30 AM Eastern (ready by about 10; backup start times follow in case GitHub skips one), GitHub runs `jobtracker.py`. It reads each company's job board, keeps jobs that fit the filters, and rebuilds the page. Jobs found that morning are listed under "New today". A job that disappears from its company's board for three days is dropped.

## Changing what it looks for

- `companies.txt`: the companies to check. Add a company by adding a line with its name. Instructions are at the top of the file.
- `settings.json`: the filters. Distance from home, how many years of experience a posting may ask for, title words to include and exclude, and phrases that rule a job out, such as commission only.

## Small companies

Many small firms post only on job sites. Two free services can add those jobs to the page. Each needs a key, saved in the repo's Settings, Secrets and variables, Actions:

- JSearch (on RapidAPI): secret `RAPIDAPI_KEY`. Pulls listings from Google's job search and prefers links to the company's own site.
- Adzuna: secrets `ADZUNA_APP_ID` and `ADZUNA_APP_KEY`.

