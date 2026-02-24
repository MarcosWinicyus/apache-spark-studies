import kagglehub
import os
import shutil

def download_and_move(dataset_handle, target_dir_name):
    print(f"Downloading {dataset_handle}...")
    try:
        # Download latest version
        path = kagglehub.dataset_download(dataset_handle)
        print("Path to dataset files:", path)
        
        # Define target directory
        project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        target_dir = os.path.join(project_root, "data", "financial", target_dir_name)
        
        # Create target directory if it doesn't exist
        os.makedirs(target_dir, exist_ok=True)
        
        # Move files
        for filename in os.listdir(path):
            source_file = os.path.join(path, filename)
            target_file = os.path.join(target_dir, filename)
            
            # Check if it's a file before moving
            if os.path.isfile(source_file):
                print(f"Moving {filename} to {target_dir}...")
                shutil.copy2(source_file, target_file)
            elif os.path.isdir(source_file):
                 print(f"Moving directory {filename} to {target_dir}...")
                 if os.path.exists(target_file):
                     shutil.rmtree(target_file)
                 shutil.copytree(source_file, target_file)

        # Post-processing: Flatten and Decompress
        print("Post-processing files...")
        for root, dirs, files in os.walk(target_dir):
            # Flatten: If directory name matches file name inside (case-insensitive check)
            for dirname in dirs:
                dir_path = os.path.join(root, dirname)
                # Check files inside this dir
                try:
                    for subfile in os.listdir(dir_path):
                        # If subfile is the same as dirname (ignoring case or exact match)
                        if subfile.lower() == dirname.lower() or \
                           subfile.lower() == dirname.replace(".csv", "").lower() + ".csv":
                            
                            src = os.path.join(dir_path, subfile)
                            dst = os.path.join(root, subfile)
                            
                            # Handle collision if destination exists (e.g. from previous run)
                            if os.path.exists(dst):
                                os.remove(dst)
                                
                            print(f"Flattening: Moving {subfile} from {dirname} to {root}")
                            shutil.move(src, dst)
                    
                    # If directory is empty now, remove it
                    if not os.listdir(dir_path):
                        os.rmdir(dir_path)
                except Exception as e:
                    print(f"Error flattening {dirname}: {e}")

        # Decompress .gz files
        import gzip
        for filename in os.listdir(target_dir):
            if filename.endswith(".gz"):
                gz_path = os.path.join(target_dir, filename)
                out_path = gz_path[:-3] # Remove .gz
                
                print(f"Decompressing {filename}...")
                with gzip.open(gz_path, 'rb') as f_in:
                    with open(out_path, 'wb') as f_out:
                        shutil.copyfileobj(f_in, f_out)
                
                print(f"Removing compressed file {filename}...")
                os.remove(gz_path)

        print(f"Successfully downloaded and processed {dataset_handle} to {target_dir}")
        
    except Exception as e:
        print(f"Error downloading {dataset_handle}: {e}")

if __name__ == "__main__":
    # Lending Club Dataset
    download_and_move("wordsforthewise/lending-club", "lending_club")
    

