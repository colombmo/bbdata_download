# BBData download
```
Update: BBData has been stopped :( This code is now deprecated.
```

Pipeline for quick downléad of chunks of data from BBData.

## Project Setup (using uv)

1. Clone the repo
    ```
    git clone git@github.com:colombmo/bbdata_download.git
    
    cd bbdata_download
    ```

2. Sync the environment with uv
    `uv sync`

    This installs all required packages and sets up the environment.

3. Create a .env
    Create a `.env` file where you define the keys for bbdata: `USER_ID` and `BBDATA_KEY`

4. Open the project (VS code recommended)
    VS Code would automatically use the uv environment for the project. Not sure for other stuff.

5. Run notebooks or Python files
    Open any .ipynb file in VS Code


## Alternative
Use your own `venv` and install the packages via the `requirements.txt` file
