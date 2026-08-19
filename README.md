# poe2trade

Monitor live Path of Exile 2 trade searches from your terminal. The app prints matching listings and their prices.

**The app requests travel automatically** when a listing includes a hideout token. Check your filters and price limits before starting. After each travel attempt, enter `c` to continue processing listings.

## 1. Build the app

Install a full JDK 21 and sbt. The project pins sbt 2.0.6 in `project/build.properties`. From the repository root, run the following commands on macOS or Windows.

```sh
java -version
sbt stage
```

`sbt stage` compiles the app and creates the launchers and libraries under `target/`. Run it again after changing the source code or build settings. The scripts below run the staged build directly.

## 2. Copy a trade search

1. Sign in to the [PoE 2 trade website](https://www.pathofexile.com/trade2) and select your league.
2. Open your browser's developer tools and select **Network**. Filter by `trade2/search`.
3. Set your filters on the trade page and click **Search**. If you already ran the search, run it again with the Network tab open.
4. Select the **POST** request whose URL contains `/api/trade2/search/`. In Chrome or Edge, open **Payload** and select **View source** next to **Request Payload**.
5. Copy the entire JSON request body, from the opening `{` to the closing `}`, including both `query` and `sort`. Leave out the response, headers, cookies and any cURL command.

Repeat for each search you want to monitor. All searches use the same league.

## 3. Save the queries

Create the `ignore` directory in the repository root if needed. Save a file named `ignore/queries.conf` inside it. Git ignores this directory.

The file uses HOCON. Each entry in `poe2.queries` must be a **string**. Paste one complete JSON payload between each pair of triple quotes (`"""`). Keep the JSON quotes as copied. Separate entries with commas.

```hocon
poe2.queries = [
  """
  {
    "query": {
      "status": { "option": "securable" },
      "name": "Headhunter",
      "type": "Heavy Belt",
      "stats": [{ "type": "and", "filters": [] }]
    },
    "sort": { "price": "asc" }
  }
  """,
  """
  {
    "query": {
      "status": { "option": "securable" },
      "type": "Sapphire Ring",
      "stats": [{ "type": "and", "filters": [] }]
    },
    "sort": { "price": "asc" }
  }
  """
]
```

Replace the examples with your own searches, including any price limits. For a single search, delete the second entry and the comma after the first. The app supports up to 20 simultaneous searches.

## 4. Set the environment and run

| Variable | Value |
| --- | --- |
| `POE_SESSION` | The value of your signed-in browser's `POESESSID` cookie, without the `POESESSID=` prefix. |
| `POE_LEAGUE` | The exact league name selected on the trade site, including spaces. If omitted, the app defaults to `Conquerors of Wraeclast`. |
| `CONFIG_OVERRIDE` | The path to your `queries.conf` file. The commands below use an absolute path. |

In Chrome or Edge, find `POESESSID` under **Developer Tools → Application → Storage → Cookies → https://www.pathofexile.com**. Treat its value like a password. The commands below prompt for it without displaying it or saving it in shell history.

Run the commands from the repository root in the same terminal. Replace the sample league with yours. Keep `poe2.session` and `poe2.league` out of the override file because values there take precedence over the environment settings.

### macOS (zsh or Bash)

```sh
export POE_LEAGUE="Conquerors of Wraeclast"
export CONFIG_OVERRIDE="$PWD/ignore/queries.conf"
{
  printf 'POESESSID: '
  read -rs POE_SESSION
  printf '\n'
  export POE_SESSION
  ./cli.sh run
}
```

### Windows (PowerShell)

```powershell
$env:POE_LEAGUE = "Conquerors of Wraeclast"
$env:CONFIG_OVERRIDE = (Resolve-Path ".\ignore\queries.conf").Path
$session = Read-Host "POESESSID" -AsSecureString
$env:POE_SESSION = [System.Net.NetworkCredential]::new("", $session).Password
.\cli.bat run
```

The app reads the override file at startup. After editing your searches, restart the app in the same terminal with `./cli.sh run` or `.\cli.bat run`. Changes to this file do not require another build.

## 5. Monitor listings

Look for `query registry connected to 0` for the first search. Searches are numbered from zero in file order. At the `poe>` prompt, enter one of these commands.

| Command | Action |
| --- | --- |
| `c` | Continue processing after a travel attempt. |
| `se` | Skip incoming listings. |
| `sd` | Resume processing incoming listings. |
| `help` | Show the available commands. |
| `quit` | Stop monitoring and exit the app. |

## Troubleshooting

- **Staged launcher missing** — Run `sbt stage` from the repository root and check that it finishes successfully.
- **Missing `poe2.queries`** — Check that `CONFIG_OVERRIDE` points to the saved file and that the file contains `poe2.queries`. The bundled configuration has no default searches.
- **Wrong query type or invalid JSON** — Check that each payload is wrapped in triple quotes and contains the full request body. Copy it again using **View source** if necessary.
- **Authentication fails** — Sign in again, refresh `POE_SESSION` in the terminal you use to launch the app, and check that the override file does not contain an old `poe2.session` value.
