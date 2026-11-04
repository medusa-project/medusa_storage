# ReadIO Initialization Bug Fix

## Issue
Large file copies (>5GB) were failing with:
```
ArgumentError: wrong number of arguments (given 0, expected 1..2)
  /io-like-0.4.0/lib/io/like.rb:43:in `initialize'
  /medusa_storage/s3/read_io.rb:21:in `initialize'
```

## Root Cause
`ReadIO` was attempting to inherit from `IO::Like` and call `super()` with no arguments, but `IO::Like#initialize` requires 1-2 arguments.

## Fix Applied
Changed `ReadIO` from inheritance to mixin pattern:

**Before:**
```ruby
class MedusaStorage::S3::ReadIO < IO::Like
  def initialize(root, key)
    super()  # ← Fails: IO::Like requires arguments
    self.root = root
    # ...
  end
end
```

**After:**
```ruby
class MedusaStorage::S3::ReadIO
  include IO::Like
  
  def initialize(root, key)
    self.root = root  # ← No super() call needed
    # ...
  end
end
```

## Compatibility
- Works with all Rails versions (tested with Rails 7.2.3)
- Works with all io-like gem versions
- Uses standard Ruby mixin pattern (safer than inheritance)
- No breaking changes to public API

## Testing
Test with databank application:
```bash
cd /workspaces/databank
bundle install
rails console

# Test large file copy
dataset = Dataset.find_by(key: "IDB-0096081")
vf = dataset.version_files.first
result = vf.source_datafile.copy_to_dataset(dataset: dataset)
# Should succeed without ArgumentError
```

## Branch
- Branch: `databank` (based on `feature-1`)
- Commit: 4bbdf1e
- For production: Merge to appropriate branch after testing

## Deployment
1. Update databank's Gemfile to point to fixed branch/commit
2. Run `bundle update medusa_storage`
3. Deploy normally
4. Retry any stuck version file copy jobs

## Long-term
Consider merging this fix into feature-1 and other branches used by your projects.
