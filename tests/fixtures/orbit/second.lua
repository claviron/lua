local orbital = require "claviron.orbit.orbital"
local n = orbital.open(arg[1])
assert(n:get() == math.maxinteger and n:kind() == "int")
